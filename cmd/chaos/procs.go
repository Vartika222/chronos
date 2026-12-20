package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"chronos/examples/payment"

	toxiproxy "github.com/Shopify/toxiproxy/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
)

// proc is a child process the experiment can start, SIGKILL, pause and resume.
type proc struct {
	name, bin, log string
	args, env      []string

	mu     sync.Mutex
	cmd    *exec.Cmd
	done   chan struct{} // closed when the process exits
	paused bool
	n      int // incarnation, bumped on every start
}

func (p *proc) alive() bool {
	if p.done == nil {
		return false
	}
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

func (p *proc) start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.alive() {
		return nil
	}
	f, err := os.OpenFile(p.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(p.bin, p.args...)
	cmd.Env = append(os.Environ(), p.env...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		_ = f.Close()
		return err
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); _ = f.Close(); close(done) }()
	p.cmd, p.done, p.paused = cmd, done, false
	p.n++
	return nil
}

// kill SIGKILLs the process and waits for it to exit; false if it wasn't running.
func (p *proc) kill() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.alive() {
		return false
	}
	_ = p.cmd.Process.Kill()
	<-p.done
	p.paused = false
	return true
}

func (p *proc) pause() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.alive() || p.paused {
		return false
	}
	p.paused = p.cmd.Process.Signal(syscall.SIGSTOP) == nil
	return p.paused
}

func (p *proc) resume() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.alive() && p.paused {
		_ = p.cmd.Process.Signal(syscall.SIGCONT)
		p.paused = false
	}
}

func (p *proc) incarnation() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.n
}

// pick returns a random running, unpaused process, or nil.
func pick(ps []*proc) *proc {
	for _, i := range rand.Perm(len(ps)) {
		p := ps[i]
		p.mu.Lock()
		ok := p.alive() && !p.paused
		p.mu.Unlock()
		if ok {
			return p
		}
	}
	return nil
}

// toxi drives Toxiproxy's HTTP API: one proxy per server, between it and its workers.
type toxi struct{ url string }

func (t *toxi) do(method, path string, body any) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, t.url+path, r)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s %s: %s %s", method, path, resp.Status, msg)
	}
	return nil
}

func (t *toxi) reset() error { return t.do("POST", "/reset", nil) }

// setup starts Toxiproxy inside this process and creates the proxies. In-process and on 127.0.0.1,
// not the Docker image: on Docker Desktop for Mac the host -> container -> host hops refused
// connections and cost 40% of throughput with no fault injected.
func (t *toxi) setup() error {
	srv := toxiproxy.NewServer(toxiproxy.NewMetricsContainer(prometheus.NewRegistry()), zerolog.Nop())
	go func() { _ = srv.Listen(toxiAddr) }()
	var err error
	for range 50 {
		if err = t.reset(); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		return err
	}
	var proxies []map[string]any
	for i := range 2 {
		proxies = append(proxies, map[string]any{"name": fmt.Sprintf("server%d", i+1), "enabled": true,
			"listen": fmt.Sprintf("127.0.0.1:%d", proxyPort+i), "upstream": fmt.Sprintf("127.0.0.1:%d", serverPort+i)})
	}
	return t.do("POST", "/populate", proxies)
}

// degrade adds (or removes) 200ms ±50ms response latency and a reset of 1% of connections on both proxies.
func (t *toxi) degrade(on bool) error {
	for i := range 2 {
		p := fmt.Sprintf("/proxies/server%d/toxics", i+1)
		if !on {
			_ = t.do("DELETE", p+"/latency", nil)
			_ = t.do("DELETE", p+"/resets", nil)
			continue
		}
		if err := t.do("POST", p, map[string]any{"name": "latency", "type": "latency", "stream": "downstream",
			"toxicity": 1.0, "attributes": map[string]int{"latency": 200, "jitter": 50}}); err != nil {
			return err
		}
		if err := t.do("POST", p, map[string]any{"name": "resets", "type": "reset_peer", "stream": "upstream",
			"toxicity": 0.01, "attributes": map[string]int{"timeout": 0}}); err != nil {
			return err
		}
	}
	return nil
}

func (t *toxi) enable(name string, on bool) error {
	return t.do("POST", "/proxies/"+name, map[string]bool{"enabled": on})
}

// provider is the fake payment provider: examples/payment's idempotent ledger, plus a note of which
// run and step sent each key, and a lost acknowledgement on 2% of calls (recorded, then a 502).
type provider struct {
	ledger   *payment.Ledger
	h        http.Handler
	mu       sync.Mutex
	owner    map[string][2]string // key -> execution id, step
	lostAcks atomic.Int64
}

func newProvider() *provider {
	l := payment.NewLedger()
	return &provider{ledger: l, h: l.Handler(), owner: map[string][2]string{}}
}

func (p *provider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var m struct {
		Key         string `json:"key"`
		ExecutionID string `json:"execution_id"`
		Step        string `json:"step"`
	}
	if json.Unmarshal(body, &m) == nil && m.Key != "" {
		p.mu.Lock()
		if _, ok := p.owner[m.Key]; !ok {
			p.owner[m.Key] = [2]string{m.ExecutionID, m.Step}
		}
		p.mu.Unlock()
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	rec := httptest.NewRecorder()
	p.h.ServeHTTP(rec, r)
	if r.Method == http.MethodPost && rec.Code < 300 && rand.Float64() < 0.02 {
		p.lostAcks.Add(1)
		http.Error(w, "lost acknowledgement", http.StatusBadGateway)
		return
	}
	w.WriteHeader(rec.Code)
	_, _ = w.Write(rec.Body.Bytes())
}
