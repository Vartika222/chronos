// chronos-server runs the API, coordinator, dispatcher and lease sweeper in one process.
// Run as many as you like against the same Postgres; they coordinate only through it.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"chronos/db"
	"chronos/internal/api"
	"chronos/internal/engine"
	"chronos/ui"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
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
	go e.Run(ctx)

	mux := http.NewServeMux()
	mux.Handle("/", api.Handler(e, log, os.Getenv("CHRONOS_API_KEY")))
	mux.Handle("/ui/", ui.Handler()) // static files only; the console calls /v1 with the key the user enters
	mux.Handle("GET /{$}", http.RedirectHandler("/ui/", http.StatusFound))
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second,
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
		return err
	}
	return nil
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
