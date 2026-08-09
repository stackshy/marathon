package store

import (
	"context"
	"fmt"

	"marathon/internal/models"
)

type QuarantineStore struct{}

func (QuarantineStore) Add(ctx context.Context, db DB, runID int64, rowKey, errMsg string) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO quarantined_rows (run_id, row_key, error)
		VALUES ($1, $2, $3)`, runID, rowKey, errMsg)
	if err != nil {
		return fmt.Errorf("quarantine row %s of run %d: %w", rowKey, runID, err)
	}

	return nil
}

func (QuarantineStore) ListForRun(ctx context.Context, db DB, runID int64) ([]models.QuarantinedRow, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, run_id, row_key, error, retry_state, created_at
		FROM quarantined_rows WHERE run_id = $1 ORDER BY id`, runID)
	if err != nil {
		return nil, fmt.Errorf("list quarantine for run %d: %w", runID, err)
	}
	defer rows.Close()

	out := []models.QuarantinedRow{}

	for rows.Next() {
		var q models.QuarantinedRow

		if err := rows.Scan(&q.ID, &q.RunID, &q.RowKey, &q.Error, &q.RetryState, &q.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan quarantine row: %w", err)
		}

		out = append(out, q)
	}

	return out, rows.Err()
}

// PendingKeys returns the cursor keys of rows still awaiting retry.
func (QuarantineStore) PendingKeys(ctx context.Context, db DB, runID int64) ([]string, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT row_key FROM quarantined_rows
		WHERE run_id = $1 AND retry_state = 'pending' ORDER BY id`, runID)
	if err != nil {
		return nil, fmt.Errorf("pending quarantine keys for run %d: %w", runID, err)
	}
	defer rows.Close()

	var keys []string

	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, fmt.Errorf("scan quarantine key: %w", err)
		}

		keys = append(keys, k)
	}

	return keys, rows.Err()
}

// MarkResolved records that a previously-quarantined row succeeded on retry.
func (QuarantineStore) MarkResolved(ctx context.Context, db DB, runID int64, rowKey string) error {
	_, err := db.ExecContext(ctx, `
		UPDATE quarantined_rows SET retry_state = 'resolved'
		WHERE run_id = $1 AND row_key = $2 AND retry_state <> 'resolved'`, runID, rowKey)
	if err != nil {
		return fmt.Errorf("resolve quarantine row %s of run %d: %w", rowKey, runID, err)
	}

	return nil
}

func (QuarantineStore) CountForRun(ctx context.Context, db DB, runID int64) (int64, error) {
	var n int64

	err := db.QueryRowContext(ctx,
		`SELECT count(*) FROM quarantined_rows WHERE run_id = $1 AND retry_state = 'pending'`,
		runID).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count quarantine for run %d: %w", runID, err)
	}

	return n, nil
}
