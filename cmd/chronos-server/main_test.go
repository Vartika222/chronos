package main

import (
	"io"
	"log/slog"
	"maps"
	"net"
	"testing"
	"time"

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
	defer l.Close()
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
