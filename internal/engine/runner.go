// Package engine is the data plane: it walks a target table in keyset
// batches, applies the task's operation, and checkpoints after every batch
// so a crashed run resumes exactly where it stopped.
package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // target-DB driver

	"marathon/internal/engine/batch"
	"marathon/internal/engine/throttle"
	"marathon/internal/models"
	"marathon/internal/store"
)

const pausePollInterval = 500 * time.Millisecond

// Runner executes one run of one task. It is crash-safe by design: the only
// state it trusts is the control store (run row + checkpoints).
//
// Delivery semantics: at-least-once per batch. The operation commits on the
// target before the checkpoint commits on the control store, so a crash in
// between re-applies exactly one batch on resume. Operations should therefore
// be idempotent (range-based UPDATE ... WHERE <cursor> >= $1 AND <cursor> <= $2
// naturally is, for typical backfills).
type Runner struct {
	db    store.DB
	log   store.Logger
	task  models.Task
	runID int64

	bucket   *throttle.Bucket
	adaptive *throttle.AIMD // non-nil when the task opts into auto-throttle
	ceiling  atomic.Int64   // live ceiling (rows/sec) for adaptive mode
	emit     ProgressFunc

	// Running counters mirror the control store so per-batch progress emits
	// don't need an extra SELECT on every batch (millions of batches at scale).
	total     int64
	processed int64
	affected  int64
	cursor    string

	batchIdx int
	// crashHook, when set, is called after a batch's operation commits on the
	// target but before its checkpoint is written — a test-only injection point
	// for simulating a crash in exactly that danger window. Always nil in prod.
	crashHook func(batchIdx int) error

	runs        store.RunStore
	checkpoints store.CheckpointStore
	events      store.EventStore
	quarantine  store.QuarantineStore
}

// ProgressFunc receives a snapshot after every committed batch. It powers the
// live websocket stream; a nil emitter is a no-op.
type ProgressFunc func(Progress)

// Progress is one live update about a run.
type Progress struct {
	RunID     int64   `json:"run_id"`
	State     string  `json:"state"`
	Processed int64   `json:"rows_processed"`
	Affected  int64   `json:"rows_affected"`
	Total     int64   `json:"rows_total"`
	Percent   float64 `json:"percent"`
	BatchRows int     `json:"batch_rows"`
	Cursor    string  `json:"cursor"`
}

func NewRunner(db store.DB, log store.Logger, task models.Task, runID int64) *Runner {
	r := &Runner{
		db:     db,
		log:    log,
		task:   task,
		runID:  runID,
		bucket: throttle.New(task.RatePerSec),
	}

	if task.Adaptive {
		r.adaptive = newAdaptive(task.RatePerSec)
		r.ceiling.Store(int64(adaptiveCeiling(task.RatePerSec)))
	}

	return r
}

// WithProgress registers a live-progress emitter.
func (r *Runner) WithProgress(fn ProgressFunc) *Runner {
	r.emit = fn
	return r
}

// SetRate changes the throttle rate (rows/sec, 0 = unlimited) of a running
// runner, live. Used by the dashboard speed slider. In adaptive mode the slider
// sets the ceiling; the controller still governs the actual rate below it. The
// ceiling is applied in the runner goroutine (via an atomic) so the AIMD is
// never mutated concurrently.
func (r *Runner) SetRate(rowsPerSec int) {
	if r.adaptive != nil {
		r.ceiling.Store(int64(adaptiveCeiling(rowsPerSec)))
		return
	}

	r.bucket.SetRate(rowsPerSec)
}

// Run blocks until the run reaches a terminal state or ctx is canceled.
func (r *Runner) Run(ctx context.Context) {
	if err := r.run(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			// Killed via API (which cancels our context) or process
			// shutting down. State is owned by whoever canceled us;
			// an orphaned 'running' row is recovered by the sweeper.
			return
		}

		r.fail(err)
	}
}

func (r *Runner) run(ctx context.Context) error {
	dialect := batch.DialectFor(r.task.TargetDriver)

	target, err := openTarget(dialect.DriverName(), r.task.TargetDSN)
	if err != nil {
		return fmt.Errorf("open target database: %w", err)
	}
	defer target.Close()

	pingCtx, cancelPing := withTimeout(ctx, 10*time.Second)
	if err := target.PingContext(pingCtx); err != nil {
		cancelPing()
		return fmt.Errorf("connect to target database: %w", err)
	}
	cancelPing()

	src := batch.Source{
		Table:        r.task.SourceTable,
		CursorColumn: r.task.CursorColumn,
		Filter:       r.task.RowFilter,
		Dialect:      dialect,
	}

	run, err := r.runs.Get(ctx, r.db, r.runID)
	if err != nil {
		return err
	}

	if run.RowsTotal < 0 {
		var total int64
		countCtx, cancelCount := withTimeout(ctx, countQueryTimeout)
		err := target.QueryRowContext(countCtx, batch.CountQuery(src)).Scan(&total)
		cancelCount()
		if err != nil {
			return fmt.Errorf("count total rows: %w", err)
		}

		if err := r.runs.SetTotal(ctx, r.db, r.runID, total); err != nil {
			return err
		}

		run.RowsTotal = total
	}

	// Seed in-memory counters from the run (handles resume where progress != 0).
	r.total = run.RowsTotal
	r.processed = run.RowsProcessed
	r.affected = run.RowsAffected
	r.cursor = run.LastCursor

	// Resume point: the run row's cursor (kept in lockstep with checkpoints).
	var after any
	if run.LastCursor != "" {
		after, err = batch.Decode(run.LastCursor)
		if err != nil {
			return fmt.Errorf("decode resume cursor: %w", err)
		}
	}

	var lastProbe time.Time

	for {
		state, err := r.runs.GetState(ctx, r.db, r.runID)
		if err != nil {
			return err
		}

		switch state {
		case models.RunPaused:
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(pausePollInterval):
			}

			continue
		case models.RunKilled:
			return nil // API already finalized the run
		case models.RunRunning:
			// proceed
		default:
			return nil // terminal state reached elsewhere; stop quietly
		}

		r.tune(ctx, target, &lastProbe)

		if err := r.bucket.Take(ctx, r.task.BatchSize); err != nil {
			return err
		}

		batchCtx, cancelBatch := withTimeout(ctx, batchQueryTimeout)

		b, err := batch.NextBounds(batchCtx, target, src, after, r.task.BatchSize)
		if err != nil {
			cancelBatch()
			return err
		}

		if b.Count == 0 {
			cancelBatch()
			return r.succeed()
		}

		affected, err := applyBatch(batchCtx, target, r.task, b, r.quarantine, r.db, r.runID, r.log)
		cancelBatch()
		if err != nil {
			return err
		}

		r.batchIdx++
		if r.crashHook != nil {
			if err := r.crashHook(r.batchIdx); err != nil {
				return err
			}
		}

		cursor, err := batch.Encode(b.Hi)
		if err != nil {
			return err
		}

		// Checkpoint AFTER the target commit: crash between the two
		// re-applies at most this one batch (at-least-once semantics).
		if err := r.checkpoints.Append(ctx, r.db, r.runID, cursor, b.Count); err != nil {
			return err
		}

		if err := r.runs.Progress(ctx, r.db, r.runID, cursor, int64(b.Count), affected); err != nil {
			return err
		}

		after = b.Hi

		// Update in-memory counters and emit from them — no extra SELECT.
		r.processed += int64(b.Count)
		r.affected += affected
		r.cursor = cursor
		r.emitProgress(string(models.RunRunning), b.Count)
	}
}

// emitProgress publishes a live update from the in-memory counters (hot path,
// no DB read).
func (r *Runner) emitProgress(state string, batchRows int) {
	if r.emit == nil {
		return
	}

	r.emit(Progress{
		RunID:     r.runID,
		State:     state,
		Processed: r.processed,
		Affected:  r.affected,
		Total:     r.total,
		Percent:   percent(r.processed, r.total),
		BatchRows: batchRows,
		Cursor:    r.cursor,
	})
}

// tune, in adaptive mode, samples target latency (rate-limited by probeInterval)
// and steers the token-bucket rate via the AIMD controller. All AIMD access is
// in this goroutine; SetRate only stores the ceiling atomically.
func (r *Runner) tune(ctx context.Context, target *sql.DB, lastProbe *time.Time) {
	if r.adaptive == nil {
		return
	}

	if !lastProbe.IsZero() && time.Since(*lastProbe) < probeInterval {
		return
	}

	*lastProbe = time.Now()

	r.adaptive.SetCeiling(float64(r.ceiling.Load()))
	rate := r.adaptive.Observe(probeLatency(ctx, target))
	r.bucket.SetRate(int(rate))
}

// emitSnapshot publishes the run's current state to live subscribers.
func (r *Runner) emitSnapshot(ctx context.Context, batchRows int) {
	if r.emit == nil {
		return
	}

	run, err := r.runs.Get(ctx, r.db, r.runID)
	if err != nil {
		return
	}

	r.emit(Progress{
		RunID:     r.runID,
		State:     string(run.State),
		Processed: run.RowsProcessed,
		Affected:  run.RowsAffected,
		Total:     run.RowsTotal,
		Percent:   percent(run.RowsProcessed, run.RowsTotal),
		BatchRows: batchRows,
		Cursor:    run.LastCursor,
	})
}

func percent(done, total int64) float64 {
	if total <= 0 {
		return 0
	}

	p := float64(done) / float64(total) * 100
	if p > 100 {
		return 100
	}

	return p
}

func (r *Runner) succeed() error {
	ctx := context.Background() // finalization must not be lost to a canceled request context

	if err := r.runs.SetState(ctx, r.db, r.runID, models.RunSucceeded, ""); err != nil {
		return err
	}

	if err := r.events.Append(ctx, r.db, r.runID, "runner", "run.succeeded", ""); err != nil {
		r.log.Errorf("run %d: audit write failed: %v", r.runID, err)
	}

	// Surface a coverage gap: keyset pagination skips rows whose cursor is NULL
	// (they never satisfy cursor > x). If we processed materially fewer rows than
	// the initial count, warn — the usual cause is a NULLable cursor column.
	if run, err := r.runs.Get(ctx, r.db, r.runID); err == nil && run.RowsTotal > 0 {
		if gap := run.RowsTotal - run.RowsProcessed; gap > 0 {
			detail := fmt.Sprintf("%d of %d rows were not walked — the cursor column %q may contain NULLs (keyset pagination skips NULL cursors)",
				gap, run.RowsTotal, r.task.CursorColumn)
			if err := r.events.Append(ctx, r.db, r.runID, "runner", "run.coverage_gap", detail); err != nil {
				r.log.Errorf("run %d: audit write failed: %v", r.runID, err)
			}
		}
	}

	r.emitSnapshot(ctx, 0)

	return nil
}

func (r *Runner) fail(cause error) {
	ctx := context.Background()

	r.log.Errorf("run %d failed: %v", r.runID, cause)

	if err := r.runs.SetState(ctx, r.db, r.runID, models.RunFailed, cause.Error()); err != nil {
		// Legal race: the run was killed/paused while we were failing.
		r.log.Errorf("run %d: could not record failure: %v", r.runID, err)
		return
	}

	if err := r.events.Append(ctx, r.db, r.runID, "runner", "run.failed", cause.Error()); err != nil {
		r.log.Errorf("run %d: audit write failed: %v", r.runID, err)
	}

	r.emitSnapshot(ctx, 0)
}
