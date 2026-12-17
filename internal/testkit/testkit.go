// Package testkit provides an isolated migrated PostgreSQL pool and fully
// wired test environment backed by qits-integrations-golib/pgtest.
package testkit

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-observability-goservice/migrations"
)

var dbSeq atomic.Int64

// Main runs a test package with an embedded Postgres lifecycle.
func Main(m *testing.M) {
	os.Exit(pgtest.Run(m))
}

// OpenDB creates a fresh database on the embedded Postgres, applies migrations,
// and returns an open db.Pool that closes automatically on t.Cleanup.
func OpenDB(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()
	adminDSN := pgtest.DSN(t)

	dbName := fmt.Sprintf("obs_test_%d_%d", os.Getpid(), dbSeq.Add(1))
	conn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin postgres: %v", err)
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+dbName); err != nil {
		conn.Close(ctx)
		t.Fatalf("create test db %s: %v", dbName, err)
	}
	_ = conn.Close(ctx)

	u, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatalf("parse admin dsn: %v", err)
	}
	u.Path = "/" + dbName

	poolCfg, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		t.Fatalf("parse pool config %s: %v", dbName, err)
	}
	pool, err := db.Open(ctx, poolCfg)
	if err != nil {
		t.Fatalf("open test pool %s: %v", dbName, err)
	}
	t.Cleanup(pool.Close)

	if _, err := migrations.Apply(ctx, pool); err != nil {
		t.Fatalf("apply migrations on %s: %v", dbName, err)
	}
	return pool
}
