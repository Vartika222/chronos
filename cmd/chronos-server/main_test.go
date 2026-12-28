package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net"
	"strings"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/internal/testdb"
)

func TestProviderLimits(t *testing.T) {
	if m, err := providerLimits(" anthropic=4, gemini=2"); err != nil || !maps.Equal(m, map[string]int{"anthropic": 4, "gemini": 2}) {
		t.Fatalf("got %v %v", m, err)
	}
	if m, err := providerLimits(""); err != nil || m != nil {
		t.Fatalf("empty: %v %v", m, err)
	}
	for _, bad := range []string{"anthropic", "anthropic=0", "=3", "a=x"} {
		if _, err := providerLimits(bad); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
}

// A server that can't take its port exits with the error instead of hanging in pool.Close.
func TestRunExitsWhenItsPortIsTaken(t *testing.T) {
	pool := testdb.New(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	t.Setenv("DATABASE_URL", pool.Config().ConnString())
	t.Setenv("ADDR", l.Addr().String())
	done := make(chan error, 1)
	go func() { done <- run(slog.New(slog.NewTextHandler(io.Discard, nil))) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("run returned nil with its port taken")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run hung after its listener failed")
	}
}

// The operator commands create a tenant whose key works, set its quota and revoke the key.
func TestAdminCommands(t *testing.T) {
	pool := testdb.New(t)
	t.Setenv("DATABASE_URL", pool.Config().ConnString())
	ctx := context.Background()
	var out strings.Builder
	if err := admin([]string{"key", "create", "acme"}, &out); err != nil {
		t.Fatal(err)
	}
	f := strings.Fields(out.String()) // id: <id> key: <key>
	if len(f) != 4 {
		t.Fatalf("output %q", out.String())
	}
	e := engine.New(pool, slog.New(slog.DiscardHandler))
	if ns, err := e.Authenticate(ctx, f[3]); err != nil || ns != "acme" {
		t.Fatalf("new key authenticates as %q, %v", ns, err)
	}
	if err := admin([]string{"quota", "acme", "5"}, &out); err != nil {
		t.Fatal(err)
	}
	var quota int
	if err := pool.QueryRow(ctx, `SELECT max_open_runs FROM tenant WHERE namespace = 'acme'`).Scan(&quota); err != nil || quota != 5 {
		t.Fatalf("quota %d, %v", quota, err)
	}
	if err := admin([]string{"key", "revoke", f[1]}, &out); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.New(pool, nil).Authenticate(ctx, f[3]); !errors.Is(err, engine.ErrNotFound) {
		t.Fatalf("revoked key: %v", err)
	}
	for _, bad := range [][]string{{"key"}, {"quota", "acme", "x"}, {"quota", "nobody", "1"}, {"key", "revoke", "nope"}, {"key", "create", "a/b"}, {"serve"}} {
		if err := admin(bad, &out); err == nil {
			t.Errorf("%v: want an error", bad)
		}
	}
}

func TestDurationEnv(t *testing.T) {
	for in, want := range map[string]time.Duration{"": time.Hour, "0": 0, "24h": 24 * time.Hour} {
		t.Setenv("D", in)
		if got, err := durationEnv("D", time.Hour); err != nil || got != want {
			t.Errorf("%q: %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"24", "-1h", "never"} {
		t.Setenv("D", in)
		if _, err := durationEnv("D", time.Hour); err == nil {
			t.Errorf("%q was accepted", in)
		}
	}
}
