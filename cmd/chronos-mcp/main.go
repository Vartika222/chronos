// Command chronos-mcp is an MCP server over stdio that lets an MCP client (Claude Desktop, an
// agent) start workflows, inspect them and send signals, e.g. a human's approval:
//
//	CHRONOS_URL=http://localhost:8080 CHRONOS_API_KEY=... chronos-mcp
//
// It talks to a Chronos server over its REST API, so it needs no database access.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"chronos/sdk/go/chronos"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func main() {
	url := os.Getenv("CHRONOS_URL")
	if url == "" {
		url = "http://localhost:8080"
	}
	c := &chronos.Client{URL: url, APIKey: os.Getenv("CHRONOS_API_KEY")}
	if err := newServer(c).Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		log.Fatal(err) // stderr: stdout carries the protocol
	}
}

type startIn struct {
	Workflow       string `json:"workflow" jsonschema:"name of a registered workflow; its latest version runs"`
	Input          any    `json:"input,omitempty" jsonschema:"the execution's input, any JSON value"`
	IdempotencyKey string `json:"idempotency_key,omitempty" jsonschema:"repeating a start with the same key returns the same execution instead of starting another"`
	TimeoutSeconds int64  `json:"timeout_seconds,omitempty" jsonschema:"if > 0, the execution ends as TIMED_OUT if still running after this many seconds"`
}

type execIn struct {
	ExecutionID string `json:"execution_id" jsonschema:"the execution's id, as returned by start_workflow"`
}

type signalIn struct {
	ExecutionID    string `json:"execution_id" jsonschema:"the execution's id"`
	Signal         string `json:"signal" jsonschema:"the signal name a signal-wait step waits for, e.g. approval"`
	Payload        any    `json:"payload,omitempty" jsonschema:"becomes the waiting step's output, e.g. {\"approved\": true}"`
	IdempotencyKey string `json:"idempotency_key,omitempty" jsonschema:"repeating a signal with the same key delivers it once"`
}

func newServer(c *chronos.Client) *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "chronos", Version: "0.8.0"}, nil)
	read := &mcp.ToolAnnotations{ReadOnlyHint: true}

	mcp.AddTool(s, &mcp.Tool{Name: "start_workflow", Description: "Start an execution of a registered Chronos workflow. Returns its id."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in startIn) (*mcp.CallToolResult, any, error) {
			id, err := c.StartWith(ctx, in.Workflow, in.Input, chronos.StartOptions{
				IdempotencyKey: in.IdempotencyKey, Timeout: time.Duration(in.TimeoutSeconds) * time.Second})
			return nil, map[string]string{"execution_id": id}, err
		})
	mcp.AddTool(s, &mcp.Tool{Name: "get_execution", Annotations: read, Description: "Get an execution's status, " +
		"each step's status, attempt, output and error, and the token spend and cost of its saved LLM calls. " +
		"A signal-wait step that is WAITING is waiting for send_signal, e.g. a human approval."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in execIn) (*mcp.CallToolResult, any, error) {
			x, err := c.GetExecution(ctx, in.ExecutionID)
			return nil, x, err
		})
	mcp.AddTool(s, &mcp.Tool{Name: "get_history", Annotations: read, Description: "Get everything that happened to an execution, in order: " +
		"steps scheduled, started, completed, failed and retried, signals, timers and compensations."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in execIn) (*mcp.CallToolResult, any, error) {
			h, err := c.History(ctx, in.ExecutionID)
			return nil, map[string]any{"events": h}, err
		})
	mcp.AddTool(s, &mcp.Tool{Name: "send_signal", Description: "Send a named signal to an execution, e.g. signal " +
		"\"approval\" with payload {\"approved\": true} to approve a step waiting for a human. The first signal-wait " +
		"step waiting for that name completes with the payload as its output; if none waits yet, the signal is kept until one does."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in signalIn) (*mcp.CallToolResult, any, error) {
			err := c.Signal(ctx, in.ExecutionID, in.Signal, in.Payload, in.IdempotencyKey)
			return nil, map[string]bool{"delivered": err == nil}, err
		})
	return s
}
