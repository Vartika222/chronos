// Package testdb gives each test its own freshly migrated Postgres database.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"sync"
	"testing"

	"chronos/db"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

var (
	containerOnce sync.Once
	containerURL  string
	containerErr  error
)

// baseURL is CHRONOS_TEST_DATABASE_URL if set, otherwise a Postgres 17 container started
// once per test binary (Testcontainers' reaper removes it when the process exits).
func baseURL(ctx context.Context) (string, error) {
	if u := os.Getenv("CHRONOS_TEST_DATABASE_URL"); u != "" {
		return u, nil
	}
	containerOnce.Do(func() {
		var c *postgres.PostgresContainer
		c, containerErr = postgres.Run(ctx, "postgres:17",
			postgres.WithDatabase("chronos"), postgres.WithUsername("chronos"), postgres.WithPassword("chronos"),
			postgres.BasicWaitStrategies())
		if containerErr == nil {
			containerURL, containerErr = c.ConnectionString(ctx, "sslmode=disable")
		}
	})
	return containerURL, containerErr
}

// New creates a database, migrates it and drops it when the test ends.
// Set CHRONOS_TEST_DATABASE_URL (a postgres:// URL for a role allowed to CREATE DATABASE)
// to reuse a running Postgres; otherwise Docker must be running.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	base, err := baseURL(ctx)
	if err != nil {
		t.Fatalf("no test database: set CHRONOS_TEST_DATABASE_URL or start Docker: %v", err)
	}
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(ctx) }()

	b := make([]byte, 6)
	_, _ = rand.Read(b)
	name := "chronos_test_" + hex.EncodeToString(b)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	pool, err := db.Open(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		c, err := pgx.Connect(ctx, base)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = c.Close(ctx) }()
		if _, err := c.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	return pool
}
