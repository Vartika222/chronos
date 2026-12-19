package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"chronos/sdk/go/chronos"

	"github.com/anthropics/anthropic-sdk-go/v2"
)

// LLM is what the research agent needs from a model: one prompt in, text and what it cost out.
// Two adapters: Claude for real runs, fakeLLM for tests and the chaos script.
type LLM interface {
	Complete(ctx context.Context, prompt string) (string, chronos.Usage, error)
}

// rateLimited is a provider's 429; the step should be retried after `after`.
type rateLimited struct{ after time.Duration }

func (e rateLimited) Error() string { return fmt.Sprintf("rate limited: retry after %v", e.after) }

func retryAfterHeader(h http.Header) time.Duration {
	if s, err := strconv.Atoi(h.Get("Retry-After")); err == nil && s > 0 {
		return time.Duration(s) * time.Second
	}
	return 5 * time.Second
}

// claudeLLM calls Claude Opus 5.5. Server-side refusal fallbacks are on: a declined request is
// re-served by a fallback model inside the same call.
type claudeLLM struct{ c anthropic.Client }

func (l claudeLLM) Complete(ctx context.Context, prompt string) (string, chronos.Usage, error) {
	msg, err := l.c.Beta.Messages.New(ctx, anthropic.BetaMessageNewParams{
		Model:     "claude-opus-5-5",
		MaxTokens: 16000,
		Messages:  []anthropic.BetaMessageParam{anthropic.NewBetaUserMessage(anthropic.NewBetaTextBlock(prompt))},
		Betas:     []anthropic.AnthropicBeta{"server-side-fallback-2026-07-01"},
		Fallbacks: anthropic.BetaFallbacksParamOfDefault(),
	})
	var apierr *anthropic.Error
	if errors.As(err, &apierr) && apierr.StatusCode == http.StatusTooManyRequests && apierr.Response != nil {
		return "", chronos.Usage{}, rateLimited{retryAfterHeader(apierr.Response.Header)}
	}
	if err != nil {
		return "", chronos.Usage{}, err
	}
	if msg.StopReason == anthropic.BetaStopReasonRefusal {
		return "", chronos.Usage{}, chronos.NonRetryable(errors.New("claude declined the request"))
	}
	var text strings.Builder
	for _, b := range msg.Content {
		if t, ok := b.AsAny().(anthropic.BetaTextBlock); ok {
			text.WriteString(t.Text)
		}
	}
	in, out := msg.Usage.InputTokens, msg.Usage.OutputTokens
	// shortcut: priced at Claude Opus 5.5's $4 / $20 per MTok even when a fallback model served it; read msg.Model if that matters.
	cost := float64(in)*4/1e6 + float64(out)*20/1e6
	return text.String(), chronos.Usage{InputTokens: in, OutputTokens: out, CostUSD: cost, Model: string(msg.Model)}, nil
}

// fakeLLM is the client for fakeServer.
type fakeLLM struct{ url string }

func (l fakeLLM) Complete(ctx context.Context, prompt string) (string, chronos.Usage, error) {
	body, _ := json.Marshal(map[string]string{"prompt": prompt})
	req, err := http.NewRequestWithContext(ctx, "POST", l.url+"/complete", bytes.NewReader(body))
	if err != nil {
		return "", chronos.Usage{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", chronos.Usage{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusTooManyRequests {
		return "", chronos.Usage{}, rateLimited{retryAfterHeader(resp.Header)}
	}
	if resp.StatusCode != http.StatusOK {
		return "", chronos.Usage{}, fmt.Errorf("fake llm: HTTP %d", resp.StatusCode)
	}
	var r struct {
		Text string        `json:"text"`
		U    chronos.Usage `json:"usage"`
	}
	return r.Text, r.U, json.NewDecoder(resp.Body).Decode(&r)
}

// fakeServer is a stand-in LLM that counts how many times each prompt was answered, so a test can
// prove no finished call was paid for twice. The first rateLimit requests get 429 Retry-After: 1.
type fakeServer struct {
	stale     bool // answer every recheck with STALE, so runs fail at recheck (the UI demo's failed run)
	latency   time.Duration
	mu        sync.Mutex
	rateLimit int
	limited   int
	answered  map[string]int
}

func newFakeServer(rateLimit int, latency time.Duration) *fakeServer {
	return &fakeServer{rateLimit: rateLimit, latency: latency, answered: map[string]int{}}
}

func (f *fakeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/stats" {
		calls, repeats, limited := f.stats()
		_, _ = fmt.Fprintf(w, "calls=%d repeats=%d rate_limited=%d\n", calls, repeats, limited)
		return
	}
	var req struct {
		Prompt string `json:"prompt"`
	}
	if r.Method != "POST" || r.URL.Path != "/complete" || json.NewDecoder(r.Body).Decode(&req) != nil {
		http.Error(w, "POST /complete {prompt}", http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	limit := f.limited < f.rateLimit
	if limit {
		f.limited++
	}
	f.mu.Unlock()
	if limit {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "rate limited", http.StatusTooManyRequests)
		return
	}
	select {
	case <-time.After(f.latency):
	case <-r.Context().Done():
		return // the caller died mid-call; it was not answered
	}
	f.mu.Lock()
	f.answered[req.Prompt]++
	f.mu.Unlock()
	h := sha256.Sum256([]byte(req.Prompt))
	text := "finding " + hex.EncodeToString(h[:4])
	if f.stale && strings.HasPrefix(req.Prompt, recheckPrompt) {
		text = "STALE: the source was retracted"
	}
	writeJSONResp(w, map[string]any{
		"text":  text,
		"usage": chronos.Usage{InputTokens: int64(len(req.Prompt) / 4), OutputTokens: 12, CostUSD: 0.0003, Model: "fake-llm"},
	})
}

// stats: answers given, answers to a prompt already answered (paid twice), and 429s sent.
func (f *fakeServer) stats() (calls, repeats, limited int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range f.answered {
		calls += n
		repeats += n - 1
	}
	return calls, repeats, f.limited
}

func writeJSONResp(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
