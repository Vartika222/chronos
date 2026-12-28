// chronos-server runs the API, coordinator, dispatcher and lease sweeper in one process.
// Run as many as you like against the same Postgres; they coordinate only through it.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof on http.DefaultServeMux, served only on PPROF_ADDR
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata" // schedules name time zones, and Windows and minimal images have no zone files

	"chronos/db"
	"chronos/internal/api"
	"chronos/internal/engine"
	"chronos/ui"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if len(os.Args) > 1 {
		if err := admin(os.Args[1:], os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "chronos-server:", err)
			os.Exit(1)
		}
		return
	}
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

const adminUsage = `usage (with DATABASE_URL set):
  chronos-server key create <namespace>       create a tenant's API key and print it once
  chronos-server key revoke <key id>
  chronos-server quota <namespace> <max open runs, 0 = no limit>`

// admin runs one operator command: tenants are managed from the server's own shell, not over the API.
func admin(args []string, out io.Writer) error {
	ctx := context.Background()
	open := func() (*engine.Engine, func(), error) {
		url := os.Getenv("DATABASE_URL")
		if url == "" {
			return nil, nil, errors.New("DATABASE_URL is required")
		}
		pool, err := db.Open(ctx, url)
		if err != nil {
			return nil, nil, err
		}
		return engine.New(pool, slog.New(slog.DiscardHandler)), pool.Close, nil
	}
	switch {
	case len(args) == 3 && args[0] == "key" && (args[1] == "create" || args[1] == "revoke"):
		e, done, err := open()
		if err != nil {
			return err
		}
		defer done()
		if args[1] == "revoke" {
			return e.RevokeKey(ctx, args[2])
		}
		id, key, err := e.CreateKey(ctx, args[2])
		if err == nil {
			_, err = fmt.Fprintf(out, "id:  %s\nkey: %s\n", id, key)
		}
		return err
	case len(args) == 3 && args[0] == "quota":
		n, err := strconv.Atoi(args[2])
		if err != nil {
			return errors.New(adminUsage)
		}
		e, done, err := open()
		if err != nil {
			return err
		}
		defer done()
		return e.SetQuota(ctx, args[1], n)
	}
	return errors.New(adminUsage)
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is required")
	}
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":8080"
	}
	pool, err := db.Open(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()

	e := engine.New(pool, log)
	if e.ProviderLimits, err = providerLimits(os.Getenv("CHRONOS_PROVIDER_LIMITS")); err != nil {
		return err
	}
	if e.ArchiveAfter, err = durationEnv("CHRONOS_ARCHIVE_AFTER", time.Hour); err != nil {
		return err
	}
	if e.DeleteAfter, err = durationEnv("CHRONOS_DELETE_AFTER", 0); err != nil {
		return err
	}
	if e.DeleteAfter > 0 && e.ArchiveAfter == 0 {
		return errors.New("CHRONOS_DELETE_AFTER deletes archived runs, but CHRONOS_ARCHIVE_AFTER=0 archives none")
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		tp, err := tracing(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tp.Shutdown(context.Background()) }()
		e.Tracer = tp.Tracer("chronos/engine")
	}
	go e.Run(ctx)
	if a := os.Getenv("PPROF_ADDR"); a != "" { // profiling on its own listener, never on the API port
		go func() {
			ps := &http.Server{Addr: a, Handler: http.DefaultServeMux, ReadHeaderTimeout: 10 * time.Second}
			log.Error("pprof listener stopped", "err", ps.ListenAndServe())
		}()
	}

	mux := http.NewServeMux()
	mux.Handle("/", api.Handler(e, log, os.Getenv("CHRONOS_API_KEY")))
	mux.Handle("/ui/", ui.Handler()) // static files only; the console calls /v1 with the key the user enters
	mux.Handle("GET /{$}", http.RedirectHandler("/ui/", http.StatusFound))
	var handler http.Handler = mux
	if e.Tracer != nil {
		handler = otelhttp.NewHandler(mux, "chronos-server")
	}
	srv := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 10 * time.Second,
		// Request contexts end on SIGTERM, so open long-polls return at once instead of stalling shutdown.
		BaseContext: func(net.Listener) context.Context { return ctx }}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	log.Info("chronos-server listening", "addr", addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		stop() // end the engine's loops first: pool.Close (deferred) waits for their connections
		return err
	}
	return nil
}

// durationEnv reads a variable holding a duration like 24h, or 0 for never.
func durationEnv(name string, unset time.Duration) (time.Duration, error) {
	s := os.Getenv(name)
	if s == "" {
		return unset, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%s: want a duration like 24h, or 0 for never, not %q", name, s)
	}
	return d, nil
}

// tracing exports spans over OTLP/HTTP to OTEL_EXPORTER_OTLP_ENDPOINT (the exporter reads the
// standard OTEL_* variables) and accepts W3C traceparent headers from callers.
func tracing(ctx context.Context) (*sdktrace.TracerProvider, error) {
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("OTLP exporter: %w", err)
	}
	name := os.Getenv("OTEL_SERVICE_NAME")
	if name == "" {
		name = "chronos-server"
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", name))))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return tp, nil
}

// providerLimits parses CHRONOS_PROVIDER_LIMITS, e.g. "anthropic=4,gemini=2": at most that many
// tasks of each provider leased at once. Every server must be given the same value.
func providerLimits(v string) (map[string]int, error) {
	if v == "" {
		return nil, nil
	}
	m := map[string]int{}
	for _, kv := range strings.Split(v, ",") {
		name, n, ok := strings.Cut(strings.TrimSpace(kv), "=")
		limit, err := strconv.Atoi(n)
		if !ok || name == "" || err != nil || limit < 1 {
			return nil, fmt.Errorf("CHRONOS_PROVIDER_LIMITS: bad entry %q, want provider=N with N >= 1", kv)
		}
		m[name] = limit
	}
	return m, nil
}
