package db_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"chronos/internal/testdb"

	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

func TestTenantMigrations(t *testing.T) {
	ctx := context.Background()
	pool := testdb.New(t) // fully migrated
	sqlDB := stdlib.OpenDBFromPool(pool)
	defer func() { _ = sqlDB.Close() }()
	p, err := goose.NewProvider(goose.DialectPostgres, sqlDB, os.DirFS("migrations"))
	if err != nil {
		t.Fatal(err)
	}
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}

	// A build that was interrupted leaves an invalid index, which the next start must replace.
	if _, err := p.DownTo(ctx, 8); err != nil {
		t.Fatal(err)
	}
	exec(`CREATE INDEX workflow_execution_open_idx ON workflow_execution (namespace)`)
	exec(`UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'workflow_execution_open_idx'::regclass`)
	if _, err := p.Up(ctx); err != nil {
		t.Fatal(err)
	}
	var valid bool
	if err := pool.QueryRow(ctx, `SELECT indisvalid FROM pg_index WHERE indexrelid = 'workflow_execution_open_idx'::regclass`).Scan(&valid); err != nil || !valid {
		t.Errorf("index valid = %v, %v after a rerun", valid, err)
	}

	// Rolling back refuses while tenants have workflows, and works once they are gone.
	exec(`INSERT INTO workflow_definition (namespace, name, version, spec) VALUES ('acme', 'wf', 1, '{}'), ('globex', 'wf', 1, '{}')`)
	if _, err := p.DownTo(ctx, 7); err == nil || !strings.Contains(err.Error(), "tenants still have workflows") {
		t.Fatalf("rollback with tenants: %v, want a refusal", err)
	}
	exec(`DELETE FROM workflow_definition`)
	if _, err := p.DownTo(ctx, 7); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Up(ctx); err != nil {
		t.Fatal(err)
	}
}
