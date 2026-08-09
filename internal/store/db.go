package store

import (
	"context"
	"database/sql"
)

// DB is the minimal control-store surface the stores need. Both GoFr's
// container.DB and the standard *sql.DB satisfy it structurally, so handlers
// pass ctx.SQL while tests pass a raw *sql.DB — no adapter required.
type DB interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Logger is the minimal logging surface used by background components.
// GoFr's logger satisfies it.
type Logger interface {
	Errorf(format string, args ...any)
	Infof(format string, args ...any)
}
