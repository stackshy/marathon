package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"marathon/internal/models"
)

// ErrActiveRunExists is returned by Create when the task already has an active
// run — the partial unique index runs_one_active_per_task rejected the insert.
// This is the atomic backstop for the check-then-insert race.
var ErrActiveRunExists = errors.New("task already has an active run")

type RunStore struct{}

const runColumns = `id, task_id, state, rows_total, rows_processed, rows_affected,
	last_cursor, error, heartbeat_at, started_at, finished_at, created_at`

func scanRun(row interface{ Scan(...any) error }) (models.Run, error) {
	var (
		r         models.Run
		heartbeat sql.NullTime
		finished  sql.NullTime
	)

	err := row.Scan(&r.ID, &r.TaskID, &r.State, &r.RowsTotal, &r.RowsProcessed, &r.RowsAffected,
		&r.LastCursor, &r.Error, &heartbeat, &r.StartedAt, &finished, &r.CreatedAt)
	if err != nil {
		return models.Run{}, err
	}

	if heartbeat.Valid {
		r.HeartbeatAt = &heartbeat.Time
	}

	if finished.Valid {
		r.FinishedAt = &finished.Time
	}

	return r, nil
}

func (RunStore) Create(ctx context.Context, db DB, taskID int64) (models.Run, error) {
	row := db.QueryRowContext(ctx, fmt.Sprintf(`
		INSERT INTO runs (task_id, state, heartbeat_at)
		VALUES ($1, $2, now())
		RETURNING %s`, runColumns), taskID, models.RunRunning)

	r, err := scanRun(row)
	if err != nil {
		// The partial unique index fires when another active run exists. Detect
		// it by the index name (portable across pq/pgx error shapes).
		if strings.Contains(err.Error(), "runs_one_active_per_task") {
			return models.Run{}, ErrActiveRunExists
		}

		return models.Run{}, fmt.Errorf("create run: %w", err)
	}

	return r, nil
}

func (RunStore) Get(ctx context.Context, db DB, id int64) (models.Run, error) {
	row := db.QueryRowContext(ctx,
		fmt.Sprintf(`SELECT %s FROM runs WHERE id = $1`, runColumns), id)

	r, err := scanRun(row)
	if err != nil {
		return models.Run{}, fmt.Errorf("get run %d: %w", id, err)
	}

	return r, nil
}

func (RunStore) GetState(ctx context.Context, db DB, id int64) (models.RunState, error) {
	var s models.RunState

	err := db.QueryRowContext(ctx, `SELECT state FROM runs WHERE id = $1`, id).Scan(&s)
	if err != nil {
		return "", fmt.Errorf("get run %d state: %w", id, err)
	}

	return s, nil
}

// SetState performs a lifecycle transition guarded at the SQL level: the
// UPDATE only applies if the current state legally allows entering `to`.
// This makes concurrent control actions (pause vs kill vs runner finishing)
// race-safe without any locking.
func (RunStore) SetState(ctx context.Context, db DB, id int64, to models.RunState, errMsg string) error {
	froms := models.AllowedInto(to)
	if len(froms) == 0 {
		return fmt.Errorf("%w: no state may enter %s", models.ErrInvalidTransition, to)
	}

	// froms are our own enum constants, never user input.
	quoted := make([]string, len(froms))
	for i, f := range froms {
		quoted[i] = "'" + string(f) + "'"
	}

	finished := "finished_at"
	if to.Terminal() {
		finished = "now()"
	} else if to == models.RunRunning {
		finished = "NULL" // resume clears any previous terminal timestamp
	}

	res, err := db.ExecContext(ctx, fmt.Sprintf(`
		UPDATE runs
		SET state = $1,
		    error = CASE WHEN $2 <> '' THEN $2 ELSE error END,
		    finished_at = %s,
		    heartbeat_at = now()
		WHERE id = $3 AND state IN (%s)`, finished, strings.Join(quoted, ", ")),
		to, errMsg, id)
	if err != nil {
		return fmt.Errorf("set run %d state to %s: %w", id, to, err)
	}

	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("set run %d state to %s: %w", id, to, err)
	}

	if n == 0 {
		return fmt.Errorf("%w: run %d cannot enter %s from its current state", models.ErrInvalidTransition, id, to)
	}

	return nil
}

// SetError records the latest error on a run without changing its state (used
// by fleet workers so the monitor can surface why a run is failing).
func (RunStore) SetError(ctx context.Context, db DB, id int64, msg string) error {
	_, err := db.ExecContext(ctx, `UPDATE runs SET error = $1 WHERE id = $2`, msg, id)
	if err != nil {
		return fmt.Errorf("set run %d error: %w", id, err)
	}

	return nil
}

func (RunStore) SetTotal(ctx context.Context, db DB, id, total int64) error {
	_, err := db.ExecContext(ctx, `UPDATE runs SET rows_total = $1 WHERE id = $2`, total, id)
	if err != nil {
		return fmt.Errorf("set run %d total: %w", id, err)
	}

	return nil
}

// Progress records a completed batch: advances the cursor, bumps counters,
// and refreshes the liveness heartbeat.
func (RunStore) Progress(ctx context.Context, db DB, id int64, cursor string, scanned, affected int64) error {
	_, err := db.ExecContext(ctx, `
		UPDATE runs
		SET last_cursor = $1,
		    rows_processed = rows_processed + $2,
		    rows_affected = rows_affected + $3,
		    heartbeat_at = now()
		WHERE id = $4`, cursor, scanned, affected, id)
	if err != nil {
		return fmt.Errorf("record run %d progress: %w", id, err)
	}

	return nil
}

func (RunStore) ListByState(ctx context.Context, db DB, state models.RunState) ([]models.Run, error) {
	rows, err := db.QueryContext(ctx,
		fmt.Sprintf(`SELECT %s FROM runs WHERE state = $1 ORDER BY id`, runColumns), state)
	if err != nil {
		return nil, fmt.Errorf("list %s runs: %w", state, err)
	}
	defer rows.Close()

	var runs []models.Run

	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, fmt.Errorf("scan run: %w", err)
		}

		runs = append(runs, r)
	}

	return runs, rows.Err()
}

// ListByTask returns a task's runs, most recent first.
func (RunStore) ListByTask(ctx context.Context, db DB, taskID int64) ([]models.Run, error) {
	rows, err := db.QueryContext(ctx,
		fmt.Sprintf(`SELECT %s FROM runs WHERE task_id = $1 ORDER BY id DESC`, runColumns), taskID)
	if err != nil {
		return nil, fmt.Errorf("list runs for task %d: %w", taskID, err)
	}
	defer rows.Close()

	runs := []models.Run{}

	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, fmt.Errorf("scan run: %w", err)
		}

		runs = append(runs, r)
	}

	return runs, rows.Err()
}

// ActiveForTask returns true when the task already has a run in a
// non-terminal state (we allow one live run per task).
func (RunStore) ActiveForTask(ctx context.Context, db DB, taskID int64) (bool, error) {
	var n int

	err := db.QueryRowContext(ctx, `
		SELECT count(*) FROM runs
		WHERE task_id = $1 AND state IN ($2, $3, $4)`,
		taskID, models.RunQueued, models.RunRunning, models.RunPaused).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("check active runs for task %d: %w", taskID, err)
	}

	return n > 0, nil
}
