package migrations_test

import (
	"context"
	"testing"

	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
	"qits.wohlben.eu/qits-observability-goservice/migrations"
)

func TestMain(m *testing.M) { testkit.Main(m) }

// OpenDB has already migrated the database, so a second Apply finds nothing
// left to run: the migrator is idempotent over the embedded set.
func TestApplyIsIdempotentOnAMigratedDatabase(t *testing.T) {
	pool := testkit.OpenDB(t)
	n, err := migrations.Apply(context.Background(), pool)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if n != 0 {
		t.Fatalf("applied %d migrations on an already migrated database, want 0", n)
	}
}
