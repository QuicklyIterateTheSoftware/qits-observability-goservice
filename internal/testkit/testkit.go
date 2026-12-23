// Package testkit provides an isolated migrated PostgreSQL pool and fully
// wired test environment backed by qits-integrations-golib/pgtest.
package testkit

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-observability-goservice/migrations"
)

// Main runs a test package with an embedded Postgres lifecycle.
func Main(m *testing.M) {
	os.Exit(pgtest.Run(m))
}

// OpenDB creates a fresh database on the embedded Postgres, applies migrations,
// and returns an open db.Pool. The pool closes and the database is dropped when
// t ends.
func OpenDB(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()

	poolCfg, err := pgxpool.ParseConfig(pgtest.Database(t, nil))
	if err != nil {
		t.Fatalf("parse pool config: %v", err)
	}
	pool, err := db.Open(ctx, poolCfg)
	if err != nil {
		t.Fatalf("open test pool: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := migrations.Apply(ctx, pool); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	return pool
}
