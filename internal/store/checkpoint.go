package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

type CheckpointStore struct{}

// Append records one committed batch. The checkpoint log is append-only.
func (CheckpointStore) Append(ctx context.Context, db DB, runID int64, cursor string, batchRows int) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO checkpoints (run_id, cursor, batch_rows)
		VALUES ($1, $2, $3)`, runID, cursor, batchRows)
	if err != nil {
		return fmt.Errorf("append checkpoint for run %d: %w", runID, err)
	}

	return nil
}

// Latest returns the most recent checkpoint cursor for a run, or "" when the
// run has never checkpointed.
func (CheckpointStore) Latest(ctx context.Context, db DB, runID int64) (string, error) {
	var cursor string

	err := db.QueryRowContext(ctx, `
		SELECT cursor FROM checkpoints
		WHERE run_id = $1 ORDER BY id DESC LIMIT 1`, runID).Scan(&cursor)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}

	if err != nil {
		return "", fmt.Errorf("latest checkpoint for run %d: %w", runID, err)
	}

	return cursor, nil
}

// CountForRun is used by tests to assert checkpoint monotonicity.
func (CheckpointStore) CountForRun(ctx context.Context, db DB, runID int64) (int64, error) {
	var n int64

	err := db.QueryRowContext(ctx, `SELECT count(*) FROM checkpoints WHERE run_id = $1`, runID).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count checkpoints for run %d: %w", runID, err)
	}

	return n, nil
}
