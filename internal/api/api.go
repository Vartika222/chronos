// Package api exposes the engine over REST/JSON.
package api

import (
	"cmp"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"chronos/internal/engine"
	"chronos/spec"
)

const (
	maxBody   = 1 << 20
	maxOutput = 32 << 20 // a step's output; over engine.BlobThreshold it is stored as a blob
)

var uuidRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

type server struct {
	e   *engine.Engine
	log *slog.Logger
}

// Handler returns the API. "Authorization: Bearer <key>" picks the namespace a /v1 request acts in:
// apiKey, the operator's, is the default namespace; any other key must be a tenant's (Engine.CreateKey).
// If apiKey is empty, requests without a key act in the default namespace too.
func Handler(e *engine.Engine, log *slog.Logger, apiKey string) http.Handler {
	s := &server{e: e, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) { // ready = can reach Postgres
		if err := e.Ping(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	mux.Handle("GET /metrics", e.MetricsHandler()) // Prometheus scrapes without the API key, like /healthz
	v1 := http.NewServeMux()
	v1.HandleFunc("POST /v1/workflows", s.registerWorkflow)
	v1.HandleFunc("GET /v1/workflows/{name}/versions/{v}", s.getWorkflow)
	v1.HandleFunc("POST /v1/workflows/{name}/executions", s.startExecution)
	v1.HandleFunc("GET /v1/executions", s.listExecutions)
	v1.HandleFunc("GET /v1/executions/counts", s.countExecutions)
	v1.HandleFunc("GET /v1/executions/{id}", s.getExecution)
	v1.HandleFunc("GET /v1/executions/{id}/attempts", s.attempts)
	v1.HandleFunc("GET /v1/executions/{id}/history", s.history)
	v1.HandleFunc("POST /v1/executions/{id}/cancel", s.cancel)
	v1.HandleFunc("POST /v1/executions/{id}/retry", s.retry)
	v1.HandleFunc("POST /v1/executions/{id}/signals", s.signal)
	v1.HandleFunc("POST /v1/tasks/poll", s.poll)
	v1.HandleFunc("POST /v1/tasks/{id}/heartbeat", s.heartbeat)
	v1.HandleFunc("POST /v1/tasks/{id}/complete", s.complete)
	v1.HandleFunc("POST /v1/tasks/{id}/memo", s.saveMemo)
	v1.HandleFunc("GET /v1/blobs/{id}", s.blob)
	v1.HandleFunc("GET /v1/workers", s.workers)
	v1.HandleFunc("GET /v1/schedules", s.schedules)
	v1.HandleFunc("PUT /v1/schedules/{name}", s.putSchedule)
	v1.HandleFunc("DELETE /v1/schedules/{name}", s.deleteSchedule)
	mux.Handle("/v1/", s.auth(apiKey, v1))
	return mux
}

func (s *server) auth(operator string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := r.Header.Get("Authorization")
		key, bearer := strings.CutPrefix(header, "Bearer ")
		if header != "" && !bearer {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		ns := engine.DefaultNamespace
		// A wrong key is refused even when keys are optional, so a revoked tenant key can't fall through to the default namespace.
		if key == "" && operator != "" || key != "" && (operator == "" || subtle.ConstantTimeCompare([]byte(key), []byte(operator)) != 1) {
			var err error
			if ns, err = s.e.Authenticate(r.Context(), key); errors.Is(err, engine.ErrNotFound) {
				http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
				return
			} else if err != nil {
				s.reply(w, r, nil, err)
				return
			}
		}
		next.ServeHTTP(w, r.WithContext(engine.WithNamespace(r.Context(), ns)))
	})
}

func (s *server) registerWorkflow(w http.ResponseWriter, r *http.Request) {
	var wf spec.Workflow
	if !s.decode(w, r, &wf) {
		return
	}
	v, err := s.e.RegisterWorkflow(r.Context(), wf)
	s.reply(w, r, map[string]any{"name": wf.Name, "version": v}, err)
}

func (s *server) getWorkflow(w http.ResponseWriter, r *http.Request) {
	v, err := strconv.Atoi(r.PathValue("v"))
	if err != nil {
		s.reply(w, r, nil, engine.ErrNotFound)
		return
	}
	wf, err := s.e.GetWorkflow(r.Context(), r.PathValue("name"), v)
	s.reply(w, r, wf, err)
}

func (s *server) startExecution(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Version   int             `json:"version"`
		Input     json.RawMessage `json:"input"`
		TimeoutMS int64           `json:"timeout_ms"` // > 0: the execution ends as TIMED_OUT after this
	}
	if !s.decode(w, r, &req) {
		return
	}
	id, err := s.e.StartExecution(r.Context(), engine.StartRequest{
		Workflow: r.PathValue("name"), Version: req.Version, Input: req.Input,
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
		Timeout:        time.Duration(req.TimeoutMS) * time.Millisecond,
	})
	s.reply(w, r, map[string]string{"id": id}, err)
}

func (s *server) getExecution(w http.ResponseWriter, r *http.Request) {
	if id, ok := s.execID(w, r); ok {
		x, err := s.e.GetExecution(r.Context(), id)
		s.reply(w, r, x, err)
	}
}

func (s *server) history(w http.ResponseWriter, r *http.Request) {
	if id, ok := s.execID(w, r); ok {
		h, err := s.e.History(r.Context(), id)
		s.reply(w, r, h, err)
	}
}

// listExecutions serves ?status=&workflow=&limit=&before= (limit 1-500, default 100), newest first. before is the
// last id of the previous page.
func (s *server) listExecutions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 100
	if l := q.Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 || n > 500 {
			s.reply(w, r, nil, fmt.Errorf("%w: limit must be 1-500", engine.ErrInvalid))
			return
		}
		limit = n
	}
	before := q.Get("before")
	if before != "" && !uuidRe.MatchString(before) {
		s.reply(w, r, nil, fmt.Errorf("%w: before must be an execution id", engine.ErrInvalid))
		return
	}
	xs, err := s.e.ListExecutions(r.Context(), q.Get("status"), q.Get("workflow"), before, limit)
	s.reply(w, r, xs, err)
}

// countExecutions serves {"STATUS": n, ...}; ?since=<RFC 3339 time> counts only executions created since then.
func (s *server) countExecutions(w http.ResponseWriter, r *http.Request) {
	var since time.Time
	if v := r.URL.Query().Get("since"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			s.reply(w, r, nil, fmt.Errorf("%w: since must be an RFC 3339 time", engine.ErrInvalid))
			return
		}
		since = t
	}
	counts, err := s.e.CountExecutions(r.Context(), since)
	s.reply(w, r, counts, err)
}

func (s *server) attempts(w http.ResponseWriter, r *http.Request) {
	if id, ok := s.execID(w, r); ok {
		a, err := s.e.Attempts(r.Context(), id)
		s.reply(w, r, a, err)
	}
}

func (s *server) cancel(w http.ResponseWriter, r *http.Request) {
	if id, ok := s.execID(w, r); ok {
		s.reply(w, r, map[string]engine.Status{"status": engine.StatusCancelled}, s.e.Cancel(r.Context(), id))
	}
}

// retry starts a new run of an execution that ended without completing and returns its id.
func (s *server) retry(w http.ResponseWriter, r *http.Request) {
	if id, ok := s.execID(w, r); ok {
		newID, err := s.e.Retry(r.Context(), id)
		s.reply(w, r, map[string]string{"id": newID}, err)
	}
}

func (s *server) signal(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name    string          `json:"name"`
		Payload json.RawMessage `json:"payload"`
	}
	id, ok := s.execID(w, r)
	if !ok || !s.decode(w, r, &req) {
		return
	}
	err := s.e.Signal(r.Context(), id, req.Name, req.Payload, r.Header.Get("Idempotency-Key"))
	s.reply(w, r, map[string]bool{"ok": true}, err)
}

func (s *server) poll(w http.ResponseWriter, r *http.Request) {
	var req struct {
		WorkerID string   `json:"worker_id"`
		Queues   []string `json:"queues"`
		WaitMS   int      `json:"wait_ms"`
	}
	if !s.decode(w, r, &req) {
		return
	}
	wait := time.Duration(req.WaitMS) * time.Millisecond
	if wait <= 0 || wait > 30*time.Second {
		wait = 30 * time.Second
	}
	t, err := s.e.Poll(r.Context(), req.WorkerID, req.Queues, wait)
	if err == nil && t == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.reply(w, r, t, err)
}

func (s *server) heartbeat(w http.ResponseWriter, r *http.Request) {
	var req struct {
		FencingToken int64 `json:"fencing_token"`
	}
	id, ok := s.taskID(w, r)
	if !ok || !s.decode(w, r, &req) {
		return
	}
	exp, err := s.e.Heartbeat(r.Context(), id, req.FencingToken)
	s.reply(w, r, map[string]any{"lease_expires_at": exp}, err)
}

func (s *server) complete(w http.ResponseWriter, r *http.Request) {
	var req struct {
		FencingToken int64           `json:"fencing_token"`
		Output       json.RawMessage `json:"output"`
		Error        *string         `json:"error"` // present, even if empty = the attempt failed
		NonRetryable bool            `json:"non_retryable"`
		RetryAfterMS int64           `json:"retry_after_ms"` // > 0: retry after this instead of the step's backoff (e.g. a 429's Retry-After)
	}
	id, ok := s.taskID(w, r)
	if !ok || !s.decodeMax(w, r, &req, maxOutput) {
		return
	}
	var err error
	if req.Error != nil {
		err = s.e.FailTask(r.Context(), id, req.FencingToken, cmp.Or(*req.Error, "unknown error"), req.NonRetryable, time.Duration(req.RetryAfterMS)*time.Millisecond)
	} else {
		err = s.e.CompleteTask(r.Context(), id, req.FencingToken, req.Output)
	}
	s.reply(w, r, map[string]bool{"ok": true}, err)
}

func (s *server) saveMemo(w http.ResponseWriter, r *http.Request) {
	var req struct {
		FencingToken int64           `json:"fencing_token"`
		Key          string          `json:"key"`
		Value        json.RawMessage `json:"value"`
		Usage        engine.Usage    `json:"usage"`
	}
	id, ok := s.taskID(w, r)
	if !ok || !s.decode(w, r, &req) {
		return
	}
	v, err := s.e.SaveMemo(r.Context(), id, req.FencingToken, req.Key, req.Value, req.Usage)
	s.reply(w, r, map[string]json.RawMessage{"value": v}, err)
}

func (s *server) blob(w http.ResponseWriter, r *http.Request) {
	if id, ok := s.execID(w, r); ok { // blob ids are UUIDs too
		b, err := s.e.GetBlob(r.Context(), id)
		s.reply(w, r, b, err)
	}
}

func (s *server) workers(w http.ResponseWriter, r *http.Request) {
	ws, err := s.e.Workers(r.Context())
	s.reply(w, r, ws, err)
}

func (s *server) schedules(w http.ResponseWriter, r *http.Request) {
	xs, err := s.e.Schedules(r.Context())
	s.reply(w, r, xs, err)
}

// putSchedule creates or replaces a schedule: {"workflow", "cron", "input", "timeout_ms"}.
func (s *server) putSchedule(w http.ResponseWriter, r *http.Request) {
	var sc engine.Schedule
	if !s.decode(w, r, &sc) {
		return
	}
	sc.Name = r.PathValue("name")
	out, err := s.e.PutSchedule(r.Context(), sc)
	s.reply(w, r, out, err)
}

func (s *server) deleteSchedule(w http.ResponseWriter, r *http.Request) {
	s.reply(w, r, map[string]bool{"ok": true}, s.e.DeleteSchedule(r.Context(), r.PathValue("name")))
}

func (s *server) execID(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := r.PathValue("id")
	if !uuidRe.MatchString(id) {
		s.reply(w, r, nil, engine.ErrNotFound)
		return "", false
	}
	return id, true
}

func (s *server) taskID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		s.reply(w, r, nil, engine.ErrNotFound)
		return 0, false
	}
	return id, true
}

func (s *server) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	return s.decodeMax(w, r, v, maxBody)
}

func (s *server) decodeMax(w http.ResponseWriter, r *http.Request, v any, limit int64) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit)).Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad request body: " + err.Error()})
		return false
	}
	return true
}

func (s *server) reply(w http.ResponseWriter, r *http.Request, v any, err error) {
	if err == nil {
		writeJSON(w, http.StatusOK, v)
		return
	}
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, engine.ErrNotFound):
		code = http.StatusNotFound
	case errors.Is(err, engine.ErrInvalid):
		code = http.StatusBadRequest
	case errors.Is(err, engine.ErrQuota):
		code = http.StatusTooManyRequests
		w.Header().Set("Retry-After", "5")
	case errors.Is(err, engine.ErrConflict), errors.Is(err, engine.ErrStaleToken):
		code = http.StatusConflict
	case r.Context().Err() != nil:
		code = http.StatusServiceUnavailable // client went away or server shutting down
	}
	msg := err.Error()
	if code == http.StatusInternalServerError {
		s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	}
	if code >= 500 {
		msg = http.StatusText(code)
	}
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
