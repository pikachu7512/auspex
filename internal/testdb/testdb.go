// Package testdb gives integration tests a migrated, empty Postgres database.
//
// Tests that use it are skipped unless TEST_DATABASE_URL is set. `make test`
// sets it to the auspex_test database from deploy/compose.yaml and runs
// packages one at a time (-p 1), because every test starts by emptying the
// shared tables.
package testdb

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/store"
)

// Open returns a pool on TEST_DATABASE_URL with the schema applied and every
// table emptied.
func Open(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; run `make test` (needs `make db-up`)")
	}
	ctx := context.Background()
	pool, err := store.Open(ctx, url)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(pool.Close)
	// TRUNCATE skips the audit_log row triggers, so the append-only rule
	// still holds for everything except test setup.
	if _, err := pool.Exec(ctx, `TRUNCATE webhook_deliveries, watches, checks, verdicts,
		outbox, audit_log RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("empty test database: %v", err)
	}
	return pool
}
