package store

import (
	"context"
	"fmt"

	"marathon/internal/models"
)

type EventStore struct{}

// Append writes one immutable audit-log entry. Audit failures are surfaced
// but callers may choose to continue — losing an audit line must never stop
// a data operation.
func (EventStore) Append(ctx context.Context, db DB, runID int64, actor, event, detail string) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO run_events (run_id, actor, event, detail)
		VALUES ($1, $2, $3, $4)`, runID, actor, event, detail)
	if err != nil {
		return fmt.Errorf("append event %q for run %d: %w", event, runID, err)
	}

	return nil
}

func (EventStore) ListForRun(ctx context.Context, db DB, runID int64) ([]models.Event, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, run_id, actor, event, detail, created_at
		FROM run_events WHERE run_id = $1 ORDER BY id`, runID)
	if err != nil {
		return nil, fmt.Errorf("list events for run %d: %w", runID, err)
	}
	defer rows.Close()

	events := []models.Event{}

	for rows.Next() {
		var e models.Event

		if err := rows.Scan(&e.ID, &e.RunID, &e.Actor, &e.Event, &e.Detail, &e.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}

		events = append(events, e)
	}

	return events, rows.Err()
}
