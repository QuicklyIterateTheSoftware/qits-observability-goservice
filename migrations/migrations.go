package migrations

import (
	"context"
	"embed"

	"qits.wohlben.eu/qits-integrations-golib/db"
)

//go:embed *.sql
var FS embed.FS

// Apply runs all embedded SQL migrations against pool.
func Apply(ctx context.Context, pool *db.Pool) (int, error) {
	return db.Migrate(ctx, pool, FS, db.MigrateOptions{})
}
