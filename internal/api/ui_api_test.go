package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"chronos/internal/api"
	"chronos/internal/engine"
	"chronos/internal/testdb"
	"chronos/sdk/go/chronos"
	"chronos/spec"
)

// The read endpoints the UI needs beyond the SDK: list executions and per-step attempts.
func TestListExecutionsAndAttempts(t *testing.T) {
	pool := testdb.New(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	e := engine.New(pool, log)
	srv := httptest.NewServer(api.Handler(e, log, ""))
	defer srv.Close()
	ctx := context.Background()

	noWait := &spec.RetryPolicy{MaxAttempts: 3, BackoffCoefficient: 1}
	for _, name := range []string{"alpha", "beta"} {
		if _, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: name, Steps: []spec.Step{{ID: "only", Queue: name, Retry: noWait}}}); err != nil {
			t.Fatal(err)
		}
	}
	start := func(wf string) string {
		id, err := e.StartExecution(ctx, engine.StartRequest{Workflow: wf})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	a1 := start("alpha")

	// a1: first attempt fails on w1, second completes on w2.
	poll := func(worker string) *engine.Task {
		task, err := e.Poll(ctx, worker, []string{"alpha"}, 5*time.Second)
		if err != nil || task == nil {
			t.Fatalf("poll: %v %v", task, err)
		}
		return task
	}
	task := poll("w1")
	if err := e.FailTask(ctx, task.ID, task.FencingToken, "boom", false, 0); err != nil {
		t.Fatal(err)
	}
	task = poll("w2")
	if err := e.CompleteTask(ctx, task.ID, task.FencingToken, json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	a2, b1 := start("alpha"), start("beta")

	get := func(path string, want int, out any) {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != want {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("GET %s: %d %s, want %d", path, resp.StatusCode, b, want)
		}
		if out != nil {
			if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
				t.Fatal(err)
			}
		}
	}
	ids := func(xs []engine.ExecutionSummary) []string {
		var r []string
		for _, x := range xs {
			r = append(r, x.ID)
		}
		return r
	}

	var all, alpha, running, one []engine.ExecutionSummary
	get("/v1/executions", 200, &all)
	if got := ids(all); len(got) != 3 || got[0] != b1 { // newest first
		t.Errorf("all = %v, want 3 with %s first", got, b1)
	}
	get("/v1/executions?workflow=alpha", 200, &alpha)
	if len(alpha) != 2 || alpha[0].Workflow != "alpha" || alpha[0].Version != 1 {
		t.Errorf("alpha = %+v", alpha)
	}
	get("/v1/executions?status=RUNNING&workflow=alpha", 200, &running)
	if got := ids(running); len(got) != 1 || got[0] != a2 {
		t.Errorf("running alpha = %v, want [%s]", got, a2)
	}
	get("/v1/executions?limit=1", 200, &one)
	if len(one) != 1 {
		t.Errorf("limit=1 returned %d", len(one))
	}
	get("/v1/executions?limit=0", 400, nil)
	get("/v1/executions?limit=x", 400, nil)

	var counts, recent map[string]int
	get("/v1/executions/counts", 200, &counts)
	if counts["COMPLETED"] != 1 || counts["RUNNING"] != 2 || len(counts) != 2 {
		t.Errorf("counts = %v, want COMPLETED:1 RUNNING:2", counts)
	}
	get("/v1/executions/counts?since="+url.QueryEscape(time.Now().Add(time.Hour).Format(time.RFC3339)), 200, &recent)
	if len(recent) != 0 {
		t.Errorf("counts since the future = %v, want {}", recent)
	}
	get("/v1/executions/counts?since=yesterday", 400, nil)

	var att []engine.Attempt
	get("/v1/executions/"+a1+"/attempts", 200, &att)
	if len(att) != 2 {
		t.Fatalf("attempts = %+v, want 2", att)
	}
	if a := att[0]; a.StepID != "only" || a.AttemptNo != 1 || a.WorkerID != "w1" || a.Result != "FAILED" || a.Error != "boom" || a.EndedAt == nil {
		t.Errorf("first attempt = %+v", a)
	}
	if a := att[1]; a.AttemptNo != 2 || a.WorkerID != "w2" || a.Result != "COMPLETED" || a.EndedAt == nil {
		t.Errorf("second attempt = %+v", a)
	}
	var none []engine.Attempt
	get("/v1/executions/"+b1+"/attempts", 200, &none)
	if none == nil || len(none) != 0 {
		t.Errorf("unclaimed execution attempts = %#v, want []", none)
	}
	get("/v1/executions/not-a-uuid/attempts", 404, nil)
}

// Retry answers with the new run's id (409 while the run is going); /metrics needs no API key.
func TestRetryAndMetricsEndpoints(t *testing.T) {
	pool := testdb.New(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	e := engine.New(pool, log)
	srv := httptest.NewServer(api.Handler(e, log, "secret"))
	defer srv.Close()
	ctx := context.Background()
	if _, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "r", Steps: []spec.Step{{ID: "s", Queue: "r"}}}); err != nil {
		t.Fatal(err)
	}
	id, err := e.StartExecution(ctx, engine.StartRequest{Workflow: "r"})
	if err != nil {
		t.Fatal(err)
	}
	retry := func() (int, string) {
		req, _ := http.NewRequest("POST", srv.URL+"/v1/executions/"+id+"/retry", nil)
		req.Header.Set("Authorization", "Bearer secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var body struct{ ID string }
		_ = json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode, body.ID
	}
	if code, _ := retry(); code != http.StatusConflict {
		t.Fatalf("retry while running: %d, want 409", code)
	}
	if err := e.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	if code, newID := retry(); code != http.StatusOK || newID == "" || newID == id {
		t.Fatalf("retry: %d %q", code, newID)
	}

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(b), `chronos_executions_started_total{workflow="r"} 2`) {
		t.Fatalf("metrics: %d\n%s", resp.StatusCode, b)
	}
}

// Schedules and list pages over HTTP, with the Go SDK where it has the call.
func TestSchedulesAndPagesOverHTTP(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	e := engine.New(testdb.New(t), log)
	srv := httptest.NewServer(api.Handler(e, log, ""))
	defer srv.Close()
	ctx := context.Background()
	c := &chronos.Client{URL: srv.URL}
	if _, err := c.RegisterWorkflow(ctx, spec.Workflow{Name: "wf", Steps: []spec.Step{{ID: "a", Queue: "q"}}}); err != nil {
		t.Fatal(err)
	}
	get := func(path string, out any) int {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode
	}

	next, err := c.PutSchedule(ctx, "hourly", chronos.Schedule{Workflow: "wf", Cron: "0 * * * *", Input: map[string]int{"n": 1}, Timeout: time.Minute})
	if err != nil || !next.After(time.Now()) || time.Until(next) > time.Hour {
		t.Fatalf("next at %v, %v", next, err)
	}
	var list []engine.Schedule
	if get("/v1/schedules", &list); len(list) != 1 || list[0].Name != "hourly" || string(list[0].Input) != `{"n":1}` || list[0].TimeoutMS != 60_000 {
		t.Fatalf("schedules: %+v", list)
	}
	var refused *chronos.HTTPError
	if _, err := c.PutSchedule(ctx, "bad", chronos.Schedule{Workflow: "wf", Cron: "whenever"}); !errors.As(err, &refused) || refused.Status != http.StatusBadRequest {
		t.Fatalf("bad cron: %v, want 400", err)
	}
	if err := c.DeleteSchedule(ctx, "hourly"); err != nil {
		t.Fatal(err)
	}
	if get("/v1/schedules", &list); len(list) != 0 {
		t.Fatalf("still scheduled: %+v", list)
	}

	var ids []string
	for range 3 {
		id, err := c.Start(ctx, "wf", nil, "")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	var page []engine.ExecutionSummary
	if get("/v1/executions?limit=1&before="+ids[2], &page); len(page) != 1 || page[0].ID != ids[1] {
		t.Fatalf("page before %s: %+v", ids[2], page)
	}
	var msg map[string]string
	if code := get("/v1/executions?before=nonsense", &msg); code != http.StatusBadRequest {
		t.Fatalf("bad cursor: %d, want 400", code)
	}
}
