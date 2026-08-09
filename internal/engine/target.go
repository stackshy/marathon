package engine

import (
	"context"
	"database/sql"
	"time"
)

// Target-connection safety limits. A single runner/worker processes batches
// sequentially, so a small pool is plenty; capping it prevents a fleet of
// workers from exhausting the customer database's max_connections, and a
// lifetime bound recycles connections that go stale on multi-hour runs.
const (
	targetMaxOpenConns    = 4
	targetMaxIdleConns    = 2
	targetConnMaxLifetime = 30 * time.Minute

	// batchQueryTimeout bounds any single fetch/operation/probe against the
	// target so a hung query can't pin a run in "running" forever. Generous
	// enough for a large batch UPDATE, short enough to fail a wedged DB.
	batchQueryTimeout = 10 * time.Minute

	// countQueryTimeout bounds the one-time SELECT count(*) at run start, which
	// on a huge table can be a long full scan.
	countQueryTimeout = 5 * time.Minute
)

// OpenTarget opens the customer database with conservative pool limits, for
// callers outside this package (orchestrator, dry-run).
func OpenTarget(driverName, dsn string) (*sql.DB, error) { return openTarget(driverName, dsn) }

// openTarget opens the customer database with conservative pool limits.
func openTarget(driverName, dsn string) (*sql.DB, error) {
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(targetMaxOpenConns)
	db.SetMaxIdleConns(targetMaxIdleConns)
	db.SetConnMaxLifetime(targetConnMaxLifetime)

	return db, nil
}

// withTimeout derives a child context bounded by d, unless the parent is already
// sooner. Callers must call the returned cancel.
func withTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, d)
}
