package api_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"chronos/internal/api"
	"chronos/internal/engine"
	"chronos/internal/testdb"
	"chronos/sdk/go/chronos"
	"chronos/spec"

	"github.com/jackc/pgx/v5/pgxpool"
)

type tenant struct {
	t        *testing.T
	url, key string
}

// call sends one request as the tenant and returns the status and body.
func (c tenant) call(method, path, body string) (int, string) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.url+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	if c.key != "" {
		req.Header.Set("Authorization", "Bearer "+c.key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func (c tenant) ok(method, path, body string, out any) {
	c.t.Helper()
	code, b := c.call(method, path, body)
	if code != http.StatusOK {
		c.t.Fatalf("%s %s: %d %s", method, path, code, b)
	}
	if out != nil {
		if err := json.Unmarshal([]byte(b), out); err != nil {
			c.t.Fatal(err)
		}
	}
}

func tenants(t *testing.T, operatorKey string, names ...string) (*engine.Engine, []tenant) {
	t.Helper()
	log := slog.New(slog.DiscardHandler)
	e := engine.New(testdb.New(t), log)
	srv := httptest.NewServer(api.Handler(e, log, operatorKey))
	t.Cleanup(srv.Close)
	out := []tenant{{t, srv.URL, operatorKey}}
	for _, ns := range names {
		_, key, err := e.CreateKey(context.Background(), ns)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, tenant{t, srv.URL, key})
	}
	return e, out
}

const secretWF = `{"name": "wf", "steps": [{"id": "s", "queue": "q", "timeout_ms": 60000}]}`

// Another tenant (or the operator's default namespace) can neither see nor change a tenant's run,
// on any /v1 route: a new route must be added here.
func TestTenantsCannotReachEachOther(t *testing.T) {
	_, c := tenants(t, "operator", "acme", "globex")
	acme := c[1]

	big := `"` + strings.Repeat("secret", 20_000) + `"` // over the blob threshold
	acme.ok("POST", "/v1/workflows", secretWF, nil)
	var run struct{ ID string }
	acme.ok("POST", "/v1/workflows/wf/executions", `{"input": "secret"}`, &run)
	var task engine.Task
	acme.ok("POST", "/v1/tasks/poll", `{"worker_id": "w", "queues": ["q"]}`, &task)
	if task.ExecutionID != run.ID || task.Queue != "q" {
		t.Fatalf("acme polled %+v, want its own task on queue q", task)
	}
	acme.ok("POST", fmt.Sprintf("/v1/tasks/%d/memo", task.ID), fmt.Sprintf(`{"fencing_token": %d, "key": "k", "value": "secret"}`, task.FencingToken), nil)

	// A second, finished run whose output is a blob.
	var done struct{ ID string }
	acme.ok("POST", "/v1/workflows/wf/executions", `{}`, &done)
	var t2 engine.Task
	acme.ok("POST", "/v1/tasks/poll", `{"worker_id": "w", "queues": ["q"]}`, &t2)
	acme.ok("POST", fmt.Sprintf("/v1/tasks/%d/complete", t2.ID), fmt.Sprintf(`{"fencing_token": %d, "output": %s}`, t2.FencingToken, big), nil)
	var x engine.Execution
	acme.ok("GET", "/v1/executions/"+done.ID, "", &x)
	var ref struct {
		Blob string `json:"$blob"`
	}
	if err := json.Unmarshal(x.Steps[0].Output, &ref); err != nil || ref.Blob == "" {
		t.Fatalf("step output is not a blob reference: %s", x.Steps[0].Output)
	}
	acme.ok("GET", "/v1/blobs/"+ref.Blob, "", nil)

	taskPath, token := fmt.Sprintf("/v1/tasks/%d", task.ID), fmt.Sprintf(`"fencing_token": %d`, task.FencingToken)
	if code, body := acme.call("PUT", "/v1/schedules/nightly", `{"workflow": "wf", "cron": "@yearly", "input": "secret"}`); code != 200 {
		t.Fatal(code, body)
	}
	routes := []struct {
		pattern, path, body string
		want                int // the intruder's status
	}{
		{"POST /v1/workflows", "/v1/workflows", secretWF, 200}, // its own workflow of the same name, version 1
		{"GET /v1/workflows/{name}/versions/{v}", "/v1/workflows/wf/versions/1", "", 404},
		{"POST /v1/workflows/{name}/executions", "/v1/workflows/wf/executions", `{}`, 404},
		{"GET /v1/executions", "/v1/executions", "", 200},
		{"GET /v1/executions/counts", "/v1/executions/counts", "", 200},
		{"GET /v1/executions/{id}", "/v1/executions/" + run.ID, "", 404},
		{"GET /v1/executions/{id}/attempts", "/v1/executions/" + run.ID + "/attempts", "", 404},
		{"GET /v1/executions/{id}/history", "/v1/executions/" + run.ID + "/history", "", 404},
		{"POST /v1/executions/{id}/cancel", "/v1/executions/" + run.ID + "/cancel", "", 404},
		{"POST /v1/executions/{id}/retry", "/v1/executions/" + run.ID + "/retry", "", 404},
		{"POST /v1/executions/{id}/signals", "/v1/executions/" + run.ID + "/signals", `{"name": "go"}`, 404},
		{"POST /v1/tasks/poll", "/v1/tasks/poll", `{"worker_id": "w", "queues": ["q"], "wait_ms": 1}`, 204},
		{"POST /v1/tasks/poll", "/v1/tasks/poll", `{"worker_id": "w", "queues": ["acme/q"], "wait_ms": 1}`, 400},
		{"POST /v1/tasks/{id}/heartbeat", taskPath + "/heartbeat", "{" + token + "}", 404},
		{"POST /v1/tasks/{id}/complete", taskPath + "/complete", "{" + token + `, "output": 1}`, 404},
		{"POST /v1/tasks/{id}/memo", taskPath + "/memo", "{" + token + `, "key": "k", "value": 1}`, 404},
		{"GET /v1/blobs/{id}", "/v1/blobs/" + ref.Blob, "", 404},
		{"GET /v1/workers", "/v1/workers", "", 200},
		{"GET /v1/schedules", "/v1/schedules", "", 200},
		{"PUT /v1/schedules/{name}", "/v1/schedules/nightly", `{"workflow": "wf", "cron": "@yearly"}`, 404}, // acme's workflow
		{"DELETE /v1/schedules/{name}", "/v1/schedules/nightly", "", 404},
	}
	covered := map[string]bool{}
	for name, intruder := range map[string]tenant{"globex": c[2], "operator": c[0]} {
		for i := len(routes) - 1; i >= 0; i-- { // registering its own "wf" goes last, so the 404s above it are about acme's
			r := routes[i]
			covered[r.pattern] = true
			method, _, _ := strings.Cut(r.pattern, " ")
			code, body := intruder.call(method, r.path, r.body)
			if code != r.want {
				t.Errorf("%s as %s: %d %s, want %d", r.pattern, name, code, body, r.want)
			}
			if code == http.StatusBadRequest {
				continue // the error repeats the intruder's own input
			}
			if strings.Contains(body, "secret") || strings.Contains(body, run.ID) || strings.Contains(body, "acme") || strings.Contains(body, "COMPLETED") {
				t.Errorf("%s as %s leaks acme's data: %.200s", r.pattern, name, body)
			}
		}
	}
	src, err := os.ReadFile("api.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range regexp.MustCompile(`v1\.HandleFunc\("([^"]+)"`).FindAllStringSubmatch(string(src), -1) {
		if !covered[m[1]] {
			t.Errorf("route %s is not checked for tenant isolation; add it to routes", m[1])
		}
	}

	// Nothing the intruders did touched acme's run: it still holds its lease and can finish.
	acme.ok("POST", taskPath+"/complete", "{"+token+`, "output": 1}`, nil)
	acme.ok("GET", "/v1/executions/"+run.ID, "", &x)
	if x.Status != engine.StatusCompleted || x.Namespace != "acme" {
		t.Fatalf("acme's run is %s in %s", x.Status, x.Namespace)
	}
}

// Tenants may use the same workflow name, queue, worker id and idempotency key without meeting.
func TestTenantsMayShareNames(t *testing.T) {
	_, c := tenants(t, "", "acme", "globex")
	ids := map[string]string{}
	for i, tn := range c {
		cl := &chronos.Client{URL: tn.url, APIKey: tn.key}
		if v, err := cl.RegisterWorkflow(context.Background(), spec.Workflow{Name: "wf", Steps: []spec.Step{
			{ID: "s", Queue: "q", Activity: fmt.Sprintf("a%d", i)}}}); err != nil || v != 1 {
			t.Fatalf("tenant %d registered version %d, %v; want its own version 1", i, v, err)
		}
		id, err := cl.Start(context.Background(), "wf", i, "same-key")
		if err != nil {
			t.Fatal(err)
		}
		ids[id] = tn.key
	}
	if len(ids) != 3 {
		t.Fatalf("3 tenants share %d runs through one idempotency key", len(ids))
	}
	for i, tn := range c {
		var task engine.Task
		tn.ok("POST", "/v1/tasks/poll", `{"worker_id": "w", "queues": ["q"]}`, &task)
		if ids[task.ExecutionID] != tn.key || task.Activity != fmt.Sprintf("a%d", i) || string(task.Input) != fmt.Sprint(i) {
			t.Errorf("tenant %d polled another tenant's task or definition: %+v", i, task)
		}
	}
}

// Idempotency keys are free text, so the operator's "acme/k" must not be taken for acme's "k".
func TestIdempotencyKeysWithSlashesStayApart(t *testing.T) {
	_, c := tenants(t, "operator", "acme")
	ids := map[string]string{}
	for i, key := range []string{"acme/k", "k", "default/acme/k"} {
		tn := c[i%2] // operator, acme, operator
		cl := &chronos.Client{URL: tn.url, APIKey: tn.key}
		if _, err := cl.RegisterWorkflow(context.Background(), spec.Workflow{Name: "wf", Steps: []spec.Step{{ID: "s", Queue: "q"}}}); err != nil {
			t.Fatal(err)
		}
		id, err := cl.Start(context.Background(), "wf", nil, key)
		if err != nil {
			t.Fatal(err)
		}
		if other, dup := ids[id]; dup {
			t.Errorf("key %q returned the run started with key %q", key, other)
		}
		ids[id] = key
		if again, err := cl.Start(context.Background(), "wf", nil, key); err != nil || again != id {
			t.Errorf("key %q started a second run (%v)", key, err)
		}
	}
}

func TestKeysAreCheckedAndRevoked(t *testing.T) {
	ctx := context.Background()
	for _, operator := range []string{"operator", ""} { // "" = open server: no key is fine, a wrong one is not
		e, c := tenants(t, operator)
		want := http.StatusUnauthorized
		if operator == "" {
			want = http.StatusOK
		}
		if code, _ := (tenant{t, c[0].url, ""}).call("GET", "/v1/workers", ""); code != want {
			t.Errorf("no key: %d, want %d", code, want)
		}
		if code, _ := (tenant{t, c[0].url, "chr_guess"}).call("GET", "/v1/workers", ""); code != http.StatusUnauthorized {
			t.Errorf("unknown key: %d, want 401", code)
		}
		id, key, err := e.CreateKey(ctx, "acme")
		if err != nil {
			t.Fatal(err)
		}
		if err := e.RevokeKey(ctx, id); err != nil {
			t.Fatal(err)
		}
		if code, _ := (tenant{t, c[0].url, key}).call("GET", "/v1/workers", ""); code != http.StatusUnauthorized {
			t.Errorf("revoked key: %d, want 401", code)
		}
	}
}

// A tenant at its quota gets 429 until a run ends, even when many starts race for the last slots;
// other tenants are not affected.
func TestQuotaLimitsOpenRuns(t *testing.T) {
	e, c := tenants(t, "", "acme", "globex")
	acme, globex := c[1], c[2]
	if err := e.SetQuota(context.Background(), "acme", 3); err != nil {
		t.Fatal(err)
	}
	acme.ok("POST", "/v1/workflows", secretWF, nil)
	globex.ok("POST", "/v1/workflows", secretWF, nil)
	var ok, refused atomic.Int32
	var last atomic.Value
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			id, err := (&chronos.Client{URL: acme.url, APIKey: acme.key}).Start(context.Background(), "wf", nil, "")
			var he *chronos.HTTPError
			switch {
			case err == nil:
				ok.Add(1)
				last.Store(id)
			case errors.As(err, &he) && he.Status == http.StatusTooManyRequests:
				refused.Add(1)
			default:
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if ok.Load() != 3 || refused.Load() != 9 {
		t.Fatalf("%d started, %d refused; want 3 and 9", ok.Load(), refused.Load())
	}
	globex.ok("POST", "/v1/workflows/wf/executions", `{}`, nil)
	acme.ok("POST", "/v1/executions/"+last.Load().(string)+"/cancel", "", nil)
	acme.ok("POST", "/v1/workflows/wf/executions", `{}`, nil)
}

// Two requests with one idempotency key race for a tenant's last slot: both get the one run, not a 429.
func TestDuplicateStartAtTheQuotaFindsItsRun(t *testing.T) {
	ctx := context.Background()
	pool := testdb.New(t)
	e := engine.New(pool, slog.New(slog.DiscardHandler))
	if _, _, err := e.CreateKey(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if err := e.SetQuota(ctx, "acme", 1); err != nil {
		t.Fatal(err)
	}
	acme := engine.WithNamespace(ctx, "acme")
	if _, err := e.RegisterWorkflow(acme, spec.Workflow{Name: "wf", Steps: []spec.Step{{ID: "a", Queue: "q"}}}); err != nil {
		t.Fatal(err)
	}
	// Hold the tenant's lock until both starts are past their idempotency lookup.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM tenant FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	var ids [2]string
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			var err error
			if ids[i], err = e.StartExecution(acme, engine.StartRequest{Workflow: "wf", IdempotencyKey: "k"}); err != nil {
				t.Error(err)
			}
		})
	}
	time.Sleep(300 * time.Millisecond)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if ids[0] != ids[1] {
		t.Errorf("one key started two runs: %v", ids)
	}
	if _, err := e.StartExecution(acme, engine.StartRequest{Workflow: "wf", IdempotencyKey: "other"}); !errors.Is(err, engine.ErrQuota) {
		t.Errorf("a new key at the quota: %v, want ErrQuota", err)
	}
}

// One tenant's leased tasks don't use up a provider's limit for the others.
func TestProviderLimitIsPerTenant(t *testing.T) {
	ctx := context.Background()
	e := engine.New(testdb.New(t), slog.New(slog.DiscardHandler))
	e.ProviderLimits = map[string]int{"llm": 1}
	for _, ns := range []string{"acme", "globex", engine.DefaultNamespace} {
		ctx := engine.WithNamespace(ctx, ns)
		if _, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "wf", Steps: []spec.Step{
			{ID: "a", Queue: "q", Provider: "llm"}, {ID: "b", Queue: "q", Provider: "llm"}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.StartExecution(ctx, engine.StartRequest{Workflow: "wf"}); err != nil {
			t.Fatal(err)
		}
		for i, want := range []bool{true, false} {
			task, err := e.Poll(ctx, "w", []string{"q"}, 20*time.Millisecond)
			if err != nil || (task != nil) != want {
				t.Errorf("%s, claim %d: task %v, err %v; want a task: %v", ns, i+1, task, err, want)
			}
		}
	}
}

func TestOnlyBearerKeysAreAccepted(t *testing.T) {
	_, c := tenants(t, "operator")
	for header, want := range map[string]int{"Bearer operator": 200, "operator": 401, "Basic operator": 401, "Bearer ": 401} {
		r, _ := http.NewRequest("GET", c[0].url+"/v1/workers", nil)
		r.Header.Set("Authorization", header)
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("Authorization %q: %d, want %d", header, resp.StatusCode, want)
		}
	}
}

// Anything that can't be a tenant's key is refused without the database, and a flood of possible
// ones leaves most of the pool to real work.
func TestUnknownKeysDoNotTakeThePool(t *testing.T) {
	ctx := context.Background()
	pool := testdb.New(t)
	e := engine.New(pool, slog.New(slog.DiscardHandler))
	tx, err := pool.Begin(ctx) // makes every lookup wait
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `LOCK TABLE api_key`); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	for _, key := range []string{"", "guess", "chr_guess", "chr_" + strings.Repeat("x", 4096)} {
		if _, err := e.Authenticate(short, key); !errors.Is(err, engine.ErrNotFound) {
			t.Errorf("%.12q: %v, want ErrNotFound without a query", key, err)
		}
	}
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() { _, _ = e.Authenticate(short, "chr_"+rand.Text()) })
	}
	time.Sleep(200 * time.Millisecond)
	if n := pool.Stat().AcquiredConns(); n > 5 { // the lock's own, and 4 lookups
		t.Errorf("%d connections in use during a flood of unknown keys", n)
	}
	wg.Wait()
}

// Ready means Postgres answers: a pool with every connection busy is still ready.
func TestReadyzFollowsTheDatabase(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.DiscardHandler)
	pool := testdb.New(t)
	gone, err := pgxpool.New(ctx, "postgres://localhost:1/none")
	if err != nil {
		t.Fatal(err)
	}
	defer gone.Close()
	for range pool.Config().MaxConns {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
	}
	for _, tc := range []struct {
		pool *pgxpool.Pool
		want int
	}{{pool, http.StatusOK}, {gone, http.StatusServiceUnavailable}} {
		srv := httptest.NewServer(api.Handler(engine.New(tc.pool, log), log, "operator"))
		defer srv.Close()
		c := tenant{t, srv.URL, ""}
		if code, _ := c.call("GET", "/readyz", ""); code != tc.want {
			t.Errorf("readyz %d, want %d", code, tc.want)
		}
		if code, _ := c.call("GET", "/healthz", ""); code != http.StatusOK {
			t.Errorf("healthz %d: a database outage must not get servers restarted", code)
		}
	}
}
