package engine

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"marathon/internal/coord"
	"marathon/internal/engine/batch"
	"marathon/internal/engine/throttle"
	"marathon/internal/models"
	"marathon/internal/store"
)

const (
	leaseHeartbeatEvery = 2 * time.Second
	claimIdleBackoff    = 200 * time.Millisecond
)

// LeaseWorker is one worker in the data-plane fleet. It repeatedly claims a
// lease (a slice of the run's key space) from the coordination queue, processes
// that slice in throttled sub-batches, and completes the lease. Many
// LeaseWorkers across many processes share one run; each row is owned by
// exactly one lease at a time, and a dead worker's leases are reaped and
// reclaimed.
type LeaseWorker struct {
	id     string
	db     store.DB
	log    store.Logger
	queue  *coord.Queue
	task   models.Task
	runID  int64
	bucket    *throttle.Bucket
	adaptive  *throttle.AIMD // non-nil when the task opts into auto-throttle
	lastRate  int
	lastProbe time.Time
	emit      ProgressFunc

	tasks      store.TaskStore
	runs       store.RunStore
	quarantine store.QuarantineStore
}

func NewLeaseWorker(id string, db store.DB, log store.Logger, queue *coord.Queue, task models.Task, runID int64) *LeaseWorker {
	w := &LeaseWorker{
		id:       id,
		db:       db,
		log:      log,
		queue:    queue,
		task:     task,
		runID:    runID,
		bucket:   throttle.New(task.RatePerSec),
		lastRate: task.RatePerSec,
	}

	if task.Adaptive {
		w.adaptive = newAdaptive(task.RatePerSec)
	}

	return w
}

// refreshRate picks up a live throttle change (from the dashboard speed slider)
// by re-reading the task's rate. Called once per lease, so already-running fleet
// workers respond to speed changes. In adaptive mode the rate is the ceiling and
// the controller still governs the actual rate; otherwise it sets the bucket.
func (w *LeaseWorker) refreshRate(ctx context.Context) {
	rate, err := w.tasks.GetRate(ctx, w.db, w.task.ID)
	if err != nil || rate == w.lastRate {
		return
	}

	w.lastRate = rate

	if w.adaptive != nil {
		w.adaptive.SetCeiling(adaptiveCeiling(rate))
		return
	}

	w.bucket.SetRate(rate)
}

// heartbeatLoop refreshes the lease's liveness on a fixed interval until ctx is
// canceled (lease done, worker stopping, or run killed). Runs in its own
// goroutine so batch duration can never starve heartbeats.
func (w *LeaseWorker) heartbeatLoop(ctx context.Context, lease coord.Lease) {
	t := time.NewTicker(leaseHeartbeatEvery)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := w.queue.Heartbeat(context.Background(), lease, nowMillis()); err != nil {
				w.log.Errorf("run %d: heartbeat failed: %v", w.runID, err)
			}
		}
	}
}

// tune samples target latency (rate-limited) and steers the bucket rate via the
// AIMD controller. No-op unless the task opts into adaptive throttling.
func (w *LeaseWorker) tune(ctx context.Context, target *sql.DB) {
	if w.adaptive == nil {
		return
	}

	if !w.lastProbe.IsZero() && time.Since(w.lastProbe) < probeInterval {
		return
	}

	w.lastProbe = time.Now()
	w.bucket.SetRate(int(w.adaptive.Observe(probeLatency(ctx, target))))
}

func (w *LeaseWorker) WithProgress(fn ProgressFunc) *LeaseWorker {
	w.emit = fn
	return w
}

// Run processes leases until the queue is drained or ctx is canceled. A crash
// (ctx canceled, process killed) leaves the in-flight lease in `processing`,
// where the reaper requeues it for another worker.
func (w *LeaseWorker) Run(ctx context.Context) error {
	dialect := batch.DialectFor(w.task.TargetDriver)

	target, err := openTarget(dialect.DriverName(), w.task.TargetDSN)
	if err != nil {
		return fmt.Errorf("open target: %w", err)
	}
	defer target.Close()

	pingCtx, cancelPing := withTimeout(ctx, 10*time.Second)
	if err := target.PingContext(pingCtx); err != nil {
		cancelPing()
		return fmt.Errorf("connect target: %w", err)
	}
	cancelPing()

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Honor pause/kill in fleet mode: workers observe the shared run state
		// between leases, the same way the sequential runner does between batches.
		state, err := w.runs.GetState(ctx, w.db, w.runID)
		if err != nil {
			return err
		}

		switch state {
		case models.RunPaused:
			if sleep(ctx, claimIdleBackoff) != nil {
				return ctx.Err()
			}

			continue
		case models.RunRunning:
			// proceed
		default:
			return nil // killed or already terminal
		}

		lease, ok, err := w.queue.Claim(ctx, nowMillis())
		if err != nil {
			return err
		}

		if !ok {
			drained, err := w.queue.Drained(ctx)
			if err != nil {
				return err
			}

			if drained {
				return nil
			}

			if sleep(ctx, claimIdleBackoff) != nil {
				return ctx.Err()
			}

			continue
		}

		w.refreshRate(ctx) // pick up any live speed change before this lease

		if err := w.processLease(ctx, target, lease); err != nil {
			if ctx.Err() != nil {
				return ctx.Err() // killed/shutdown — leave lease for the reaper
			}

			// The lease failed (e.g. target unreachable). Requeue it (bumping the
			// failure counter) and record the error so the monitor can fail the
			// run if failures pile up with no progress.
			if rqErr := w.queue.Requeue(ctx, lease); rqErr != nil {
				w.log.Errorf("run %d: requeue failed lease: %v", w.runID, rqErr)
			}

			if seErr := w.runs.SetError(ctx, w.db, w.runID, err.Error()); seErr != nil {
				w.log.Errorf("run %d: record lease error: %v", w.runID, seErr)
			}

			return err
		}

		if err := w.queue.Complete(ctx, lease); err != nil {
			return err
		}
	}
}

// processLease walks one lease's [Lo, Hi] range in keyset sub-batches.
func (w *LeaseWorker) processLease(ctx context.Context, target *sql.DB, lease coord.Lease) error {
	dialect := batch.DialectFor(w.task.TargetDriver)
	col := dialect.QuoteIdent(w.task.CursorColumn)
	rangeFilter := fmt.Sprintf("%s >= %d AND %s <= %d", col, lease.Lo, col, lease.Hi)

	if f := w.task.RowFilter; f != "" {
		rangeFilter = "(" + f + ") AND " + rangeFilter
	}

	src := batch.Source{Table: w.task.SourceTable, CursorColumn: w.task.CursorColumn, Filter: rangeFilter, Dialect: dialect}

	// Heartbeat on a background ticker, independent of batch duration. Without
	// this, a batch slower than the reap cutoff (throttled rate, slow target)
	// would let the monitor falsely reap this still-alive lease and hand it to
	// another worker → duplicate processing. The ticker keeps the lease alive
	// for as long as this goroutine runs.
	beatCtx, stopBeat := context.WithCancel(ctx)
	defer stopBeat()

	go w.heartbeatLoop(beatCtx, lease)

	var after any

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		w.tune(ctx, target)

		if err := w.bucket.Take(ctx, w.task.BatchSize); err != nil {
			return err
		}

		batchCtx, cancelBatch := withTimeout(ctx, batchQueryTimeout)

		b, err := batch.NextBounds(batchCtx, target, src, after, w.task.BatchSize)
		if err != nil {
			cancelBatch()
			return err
		}

		if b.Count == 0 {
			cancelBatch()
			return nil
		}

		affected, err := applyBatch(batchCtx, target, w.task, b, w.quarantine, w.db, w.runID, w.log)
		cancelBatch()
		if err != nil {
			return err
		}

		cursor, _ := batch.Encode(b.Hi)
		if err := w.runs.Progress(ctx, w.db, w.runID, cursor, int64(b.Count), affected); err != nil {
			return err
		}

		w.emitSnapshot(ctx, b.Count)

		after = b.Hi
	}
}

func (w *LeaseWorker) emitSnapshot(ctx context.Context, batchRows int) {
	if w.emit == nil {
		return
	}

	run, err := w.runs.Get(ctx, w.db, w.runID)
	if err != nil {
		return
	}

	w.emit(Progress{
		RunID:     w.runID,
		State:     string(run.State),
		Processed: run.RowsProcessed,
		Affected:  run.RowsAffected,
		Total:     run.RowsTotal,
		Percent:   percent(run.RowsProcessed, run.RowsTotal),
		BatchRows: batchRows,
		Cursor:    run.LastCursor,
	})
}

func nowMillis() int64 { return time.Now().UnixMilli() }

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
