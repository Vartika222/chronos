package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"chronos/internal/api"
	"chronos/internal/engine"
	"chronos/internal/testdb"
	"chronos/sdk/go/chronos"
	"chronos/spec"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Phase 8 gate: an MCP client starts a workflow, sees it waiting for a human, approves it through
// MCP, and watches it complete.
func TestMCPStartInspectApprove(t *testing.T) {
	pool := testdb.New(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	e := engine.New(pool, log)
	ctx, cancel := context.WithCancel(context.Background())
	go e.Run(ctx)
	srv := httptest.NewServer(api.Handler(e, log, "k"))
	defer srv.Close()
	defer cancel()

	c := &chronos.Client{URL: srv.URL, APIKey: "k"}
	if _, err := c.RegisterWorkflow(ctx, spec.Workflow{Name: "refund", Steps: []spec.Step{
		{ID: "draft", Queue: "q"},
		{ID: "approve", Type: spec.SignalWait, Signal: "approval", DependsOn: []string{"draft"}},
		{ID: "pay", Queue: "q", DependsOn: []string{"approve"}},
	}}); err != nil {
		t.Fatal(err)
	}
	w := &chronos.Worker{Client: c, ID: "w", Queues: []string{"q"}, Log: log, Handlers: map[string]chronos.Handler{
		"draft": func(ctx context.Context, t *chronos.Task) (any, error) { return map[string]int{"refund_usd": 40}, nil },
		"pay": func(ctx context.Context, t *chronos.Task) (any, error) {
			var ok struct{ Approved bool }
			if err := t.Result(ctx, "approve", &ok); err != nil || !ok.Approved {
				return nil, chronos.NonRetryable(err)
			}
			return "paid", nil
		},
	}}
	go func() { _ = w.Run(ctx) }()

	st, ct := mcp.NewInMemoryTransports()
	ss, err := newServer(c).Connect(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ss.Close() }()
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cs.Close() }()

	tools, err := cs.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tl := range tools.Tools {
		names = append(names, tl.Name)
	}
	if got := strings.Join(names, ","); got != "get_execution,get_history,send_signal,start_workflow" {
		t.Fatalf("tools = %s", got)
	}

	call := func(name string, args map[string]any, out any) {
		t.Helper()
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		if res.IsError {
			t.Fatalf("%s: %s", name, res.Content[0].(*mcp.TextContent).Text)
		}
		b, _ := json.Marshal(res.StructuredContent)
		if err := json.Unmarshal(b, out); err != nil {
			t.Fatal(err)
		}
	}
	var started struct {
		ExecutionID string `json:"execution_id"`
	}
	call("start_workflow", map[string]any{"workflow": "refund", "input": map[string]string{"order": "A1"}}, &started)

	stepStatus := func() map[string]string {
		var x chronos.Execution
		call("get_execution", map[string]any{"execution_id": started.ExecutionID}, &x)
		m := map[string]string{"": x.Status}
		for _, s := range x.Steps {
			m[s.StepID] = s.Status
		}
		return m
	}
	waitFor := func(step, status string) {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
			if stepStatus()[step] == status {
				return
			}
		}
		t.Fatalf("step %q never reached %s: %v", step, status, stepStatus())
	}
	waitFor("approve", "WAITING")

	var sent struct{ Delivered bool }
	call("send_signal", map[string]any{"execution_id": started.ExecutionID, "signal": "approval", "payload": map[string]bool{"approved": true}}, &sent)
	if !sent.Delivered {
		t.Fatal("signal not delivered")
	}
	waitFor("", "COMPLETED")

	var h struct{ Events []chronos.Event }
	call("get_history", map[string]any{"execution_id": started.ExecutionID}, &h)
	var types []string
	for _, ev := range h.Events {
		types = append(types, ev.Type)
	}
	if s := strings.Join(types, " "); !strings.Contains(s, "SIGNAL") || !strings.HasSuffix(s, "WORKFLOW_COMPLETED") {
		t.Fatalf("history: %s", s)
	}

	// A bad id is a tool error the model can read, not a protocol failure.
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "get_execution", Arguments: map[string]any{"execution_id": "../workflows"}})
	if err != nil || !res.IsError {
		t.Fatalf("bad id: err=%v result=%+v", err, res)
	}
}
