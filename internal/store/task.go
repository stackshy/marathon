package store

import (
	"context"
	"fmt"

	"marathon/internal/models"
)

// Stores accept the DB explicitly so both HTTP handlers (ctx.SQL) and
// background runners (captured app container) can use them.

type TaskStore struct{}

func (TaskStore) Create(ctx context.Context, db DB, t *models.Task) error {
	err := db.QueryRowContext(ctx, `
		INSERT INTO tasks (name, connection_id, target_driver, target_dsn, source_table, cursor_column, row_filter,
		                   batch_size, operation_type, operation_sql, operation_url, rate_per_sec, schedule_seconds, adaptive)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		RETURNING id, created_at`,
		t.Name, t.ConnectionID, t.TargetDriver, t.TargetDSN, t.SourceTable, t.CursorColumn, t.RowFilter,
		t.BatchSize, t.OperationType, t.OperationSQL, t.OperationURL, t.RatePerSec, t.ScheduleSeconds, t.Adaptive,
	).Scan(&t.ID, &t.CreatedAt)
	if err != nil {
		return fmt.Errorf("create task: %w", err)
	}

	return nil
}

// GetRate returns a task's current throttle rate (rows/sec, 0 = unlimited).
func (TaskStore) GetRate(ctx context.Context, db DB, id int64) (int, error) {
	var rate int

	err := db.QueryRowContext(ctx, `SELECT rate_per_sec FROM tasks WHERE id = $1`, id).Scan(&rate)
	if err != nil {
		return 0, fmt.Errorf("get task %d rate: %w", id, err)
	}

	return rate, nil
}

// SetRate updates a task's throttle rate (rows/sec, 0 = unlimited).
func (TaskStore) SetRate(ctx context.Context, db DB, id int64, rate int) error {
	_, err := db.ExecContext(ctx, `UPDATE tasks SET rate_per_sec = $1 WHERE id = $2`, rate, id)
	if err != nil {
		return fmt.Errorf("set task %d rate: %w", id, err)
	}

	return nil
}

func (TaskStore) Get(ctx context.Context, db DB, id int64) (models.Task, error) {
	var t models.Task

	err := db.QueryRowContext(ctx, `
		SELECT id, name, connection_id, target_driver, target_dsn, source_table, cursor_column, row_filter,
		       batch_size, operation_type, operation_sql, operation_url, rate_per_sec, schedule_seconds, adaptive, created_at
		FROM tasks WHERE id = $1`, id,
	).Scan(&t.ID, &t.Name, &t.ConnectionID, &t.TargetDriver, &t.TargetDSN, &t.SourceTable, &t.CursorColumn, &t.RowFilter,
		&t.BatchSize, &t.OperationType, &t.OperationSQL, &t.OperationURL, &t.RatePerSec, &t.ScheduleSeconds, &t.Adaptive, &t.CreatedAt)
	if err != nil {
		return models.Task{}, fmt.Errorf("get task %d: %w", id, err)
	}

	return t, nil
}

func (TaskStore) List(ctx context.Context, db DB) ([]models.Task, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, name, connection_id, target_driver, target_dsn, source_table, cursor_column, row_filter,
		       batch_size, operation_type, operation_sql, operation_url, rate_per_sec, schedule_seconds, adaptive, created_at
		FROM tasks ORDER BY id DESC`)
	if err != nil {
		return nil, fmt.Errorf("list tasks: %w", err)
	}
	defer rows.Close()

	tasks := []models.Task{}

	for rows.Next() {
		var t models.Task

		if err := rows.Scan(&t.ID, &t.Name, &t.ConnectionID, &t.TargetDriver, &t.TargetDSN, &t.SourceTable, &t.CursorColumn,
			&t.RowFilter, &t.BatchSize, &t.OperationType, &t.OperationSQL, &t.OperationURL,
			&t.RatePerSec, &t.ScheduleSeconds, &t.Adaptive, &t.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan task: %w", err)
		}

		tasks = append(tasks, t)
	}

	return tasks, rows.Err()
}

// DueScheduledIDs returns the ids of recurring tasks that are due to run: they
// have a schedule, no active run, and their last run started at least
// schedule_seconds ago (or they've never run). The scheduler starts each.
func (TaskStore) DueScheduledIDs(ctx context.Context, db DB) ([]int64, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT t.id
		FROM tasks t
		WHERE t.schedule_seconds > 0
		  AND NOT EXISTS (
		        SELECT 1 FROM runs r
		        WHERE r.task_id = t.id AND r.state IN ('queued', 'running', 'paused'))
		  AND COALESCE(
		        (SELECT max(r.started_at) FROM runs r WHERE r.task_id = t.id),
		        'epoch'::timestamptz
		      ) <= now() - (t.schedule_seconds || ' seconds')::interval`)
	if err != nil {
		return nil, fmt.Errorf("find due scheduled tasks: %w", err)
	}
	defer rows.Close()

	var ids []int64

	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan due task id: %w", err)
		}

		ids = append(ids, id)
	}

	return ids, rows.Err()
}
