package chronos

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// Calls must reuse one keep-alive connection, whether or not they decode a body.
func TestCallsReuseTheConnection(t *testing.T) {
	var conns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"id": "x"}` + "\n")) // a trailing newline, like json.Encoder writes
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	c := &Client{URL: srv.URL, HTTP: &http.Client{}}
	var out struct{ ID string }
	for range 10 {
		if _, err := c.do(context.Background(), "POST", "/decoded", nil, nil, &out); err != nil {
			t.Fatal(err)
		}
		if _, err := c.do(context.Background(), "POST", "/ignored", nil, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if n := conns.Load(); n != 1 {
		t.Fatalf("20 calls opened %d connections, want 1", n)
	}
}
