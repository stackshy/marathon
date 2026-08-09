// Package orchestrator owns run lifecycles: starting runners, applying
// control actions (pause/resume/kill), and recovering orphaned runs after a
// crash or restart.
package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"gofr.dev/pkg/gofr"
	"gofr.dev/pkg/gofr/container"

	"marathon/internal/coord"
	"marathon/internal/engine"
	"marathon/internal/engine/batch"
	"marathon/internal/models"
	"marathon/internal/store"
	"marathon/internal/stream"
)

// leaseStrideBatches sets how many batches one lease covers. Larger leases mean
// less coordination overhead; smaller leases mean finer-grained recovery.
const leaseStrideBatches = 5

// deadWorkerCutoff is how long a lease may go without a heartbeat before the
// monitor assumes its worker died and requeues it. Must exceed the worker
// heartbeat interval by a comfortable margin to avoid reaping live workers.
const deadWorkerCutoff = 10 * time.Second

// stallStrikes is how many consecutive monitor ticks a fleet run may make zero
// progress while leases keep failing before the run is marked failed. At the
// 5s fleet-monitor cadence this is ~15s of "failing with no progress".
const stallStrikes = 3

var (
	ErrTaskBusy      = errors.New("task already has an active run")
	ErrUnknownAction = errors.New("unknown action (want pause, resume, or kill)")
)

// activeRun is a runner live in this process: its cancel func and the runner
// itself (so we can adjust its throttle).
type activeRun struct {
	cancel context.CancelFunc
	runner *engine.Runner
}

// stallState tracks a fleet run's progress across monitor ticks for stall
// detection (see detectStall).
type stallState struct {
	processed int64
	fails     int64
	strikes   int
}

type Orchestrator struct {
	mu     sync.Mutex
	active map[int64]*activeRun // runID → live runner

	hub *stream.Hub
	rdb *redis.Client // non-nil enables fleet (lease) mode

	stall map[int64]stallState // runID → stall tracking (fleet monitor only)

	tasks      store.TaskStore
	runs       store.RunStore
	events     store.EventStore
	quarantine store.QuarantineStore
}

// New builds a solo-mode orchestrator (control plane + embedded sequential runner).
func New(hub *stream.Hub) *Orchestrator {
	return &Orchestrator{
		active: make(map[int64]*activeRun),
		stall:  make(map[int64]stallState),
		hub:    hub,
	}
}

// NewFleet builds a fleet-mode orchestrator: StartRun plans and enqueues leases
// to Redis for a separate worker fleet to consume, instead of running them in
// this process.
func NewFleet(hub *stream.Hub, rdb *redis.Client) *Orchestrator {
	o := New(hub)
	o.rdb = rdb

	return o
}

func (o *Orchestrator) fleet() bool { return o.rdb != nil }

// StartRun creates a run for the task and launches its runner. One live run
// per task: parallel runs over the same rows would fight each other.
func (o *Orchestrator) StartRun(ctx *gofr.Context, taskID int64) (models.Run, error) {
	task, err := o.tasks.Get(ctx, ctx.SQL, taskID)
	if err != nil {
		return models.Run{}, err
	}

	if err := (store.ConnectionStore{}).ResolveInto(ctx, ctx.SQL, &task); err != nil {
		return models.Run{}, err
	}

	// Fast, friendly pre-check. The DB partial unique index is the real
	// backstop: concurrent starts that both pass this check still can't both
	// insert an active run.
	busy, err := o.runs.ActiveForTask(ctx, ctx.SQL, taskID)
	if err != nil {
		return models.Run{}, err
	}

	if busy {
		return models.Run{}, fmt.Errorf("%w: task %d", ErrTaskBusy, taskID)
	}

	run, err := o.runs.Create(ctx, ctx.SQL, taskID)
	if err != nil {
		if errors.Is(err, store.ErrActiveRunExists) {
			return models.Run{}, fmt.Errorf("%w: task %d", ErrTaskBusy, taskID)
		}

		return models.Run{}, err
	}

	if err := o.events.Append(ctx, ctx.SQL, run.ID, "api", "run.started", ""); err != nil {
		ctx.Logger.Errorf("run %d: audit write failed: %v", run.ID, err)
	}

	if o.fleet() {
		if err := o.planFleetRun(ctx, task, run.ID); err != nil {
			_ = o.runs.SetState(ctx, ctx.SQL, run.ID, models.RunFailed, err.Error())
			return models.Run{}, err
		}

		return o.runs.Get(ctx, ctx.SQL, run.ID)
	}

	o.spawn(ctx.Container, task, run.ID)

	return run, nil
}

// planFleetRun computes the run's key-space bounds, divides it into leases, and
// enqueues them for the worker fleet. Fleet mode requires an integer cursor.
func (o *Orchestrator) planFleetRun(ctx *gofr.Context, task models.Task, runID int64) error {
	dialect := batch.DialectFor(task.TargetDriver)

	target, err := engine.OpenTarget(dialect.DriverName(), task.TargetDSN)
	if err != nil {
		return fmt.Errorf("open target: %w", err)
	}
	defer target.Close()

	src := batch.Source{Table: task.SourceTable, CursorColumn: task.CursorColumn, Filter: task.RowFilter, Dialect: dialect}

	// Bound the count and min/max scans so a huge table can't hang StartRun.
	planCtx, cancelPlan := context.WithTimeout(ctx, 5*time.Minute)
	defer cancelPlan()

	var total int64
	if err := target.QueryRowContext(planCtx, batch.CountQuery(src)).Scan(&total); err != nil {
		return fmt.Errorf("count rows: %w", err)
	}

	if err := o.runs.SetTotal(ctx, ctx.SQL, runID, total); err != nil {
		return err
	}

	if total == 0 {
		// Nothing to do: seal an empty queue so the monitor finalizes it.
		return coord.NewQueue(o.rdb, runID).Enqueue(ctx, nil)
	}

	var minID, maxID int64

	if err := target.QueryRowContext(planCtx, batch.MinMaxQuery(src)).Scan(&minID, &maxID); err != nil {
		return fmt.Errorf("compute key bounds (fleet mode needs an integer cursor): %w", err)
	}

	stride := int64(task.BatchSize) * leaseStrideBatches
	leases := coord.PlanLeases(minID, maxID, stride)

	queue := coord.NewQueue(o.rdb, runID)
	if err := queue.Cleanup(ctx); err != nil {
		return err
	}

	if err := queue.Enqueue(ctx, leases); err != nil {
		return err
	}

	ctx.Logger.Infof("run %d: fleet plan = %d leases over ids [%d, %d]", runID, len(leases), minID, maxID)

	return nil
}

// MonitorFleet is the fleet-mode cron: it reaps dead workers' leases and
// finalizes runs whose queue has drained. Registered on the control plane.
func (o *Orchestrator) MonitorFleet(ctx *gofr.Context) {
	if !o.fleet() {
		return
	}

	runs, err := o.runs.ListByState(ctx, ctx.SQL, models.RunRunning)
	if err != nil {
		ctx.Logger.Errorf("fleet monitor: %v", err)
		return
	}

	cutoff := time.Now().Add(-deadWorkerCutoff).UnixMilli()

	for _, run := range runs {
		queue := coord.NewQueue(o.rdb, run.ID)

		if n, err := queue.Reap(ctx, cutoff); err != nil {
			ctx.Logger.Errorf("fleet monitor: reap run %d: %v", run.ID, err)
			continue
		} else if n > 0 {
			ctx.Logger.Infof("fleet monitor: requeued %d dead-worker lease(s) for run %d", n, run.ID)

			if err := o.events.Append(ctx, ctx.SQL, run.ID, "monitor", "leases.requeued", fmt.Sprintf("%d", n)); err != nil {
				ctx.Logger.Errorf("run %d: audit write failed: %v", run.ID, err)
			}
		}

		drained, err := queue.Drained(ctx)
		if err != nil {
			ctx.Logger.Errorf("fleet monitor: drained run %d: %v", run.ID, err)
			continue
		}

		if drained {
			if err := o.runs.SetState(ctx, ctx.SQL, run.ID, models.RunSucceeded, ""); err == nil {
				_ = o.events.Append(ctx, ctx.SQL, run.ID, "monitor", "run.succeeded", "")
				_ = queue.Cleanup(ctx)
				delete(o.stall, run.ID)
				ctx.Logger.Infof("fleet monitor: run %d succeeded", run.ID)
			}

			continue
		}

		o.detectStall(ctx, run, queue)
	}
}

// detectStall fails a fleet run whose leases are erroring with no forward
// progress — the signature of a persistently unreachable/broken target. It
// compares rows_processed and the lease-failure counter across monitor ticks:
// a healthy run (even a heavily throttled one) advances rows_processed, so only
// a run that is failing leases while making zero progress trips this.
func (o *Orchestrator) detectStall(ctx *gofr.Context, run models.Run, queue *coord.Queue) {
	fails, err := queue.Fails(ctx)
	if err != nil {
		return
	}

	prev, seen := o.stall[run.ID]
	cur := stallState{processed: run.RowsProcessed, fails: fails}

	// Progress resets the stall clock.
	if !seen || run.RowsProcessed != prev.processed {
		cur.strikes = 0
		o.stall[run.ID] = cur
		return
	}

	// No progress since last tick. If failures are also climbing, count a strike.
	if fails > prev.fails {
		cur.strikes = prev.strikes + 1
	} else {
		cur.strikes = prev.strikes
	}

	o.stall[run.ID] = cur

	if cur.strikes >= stallStrikes {
		msg := run.Error
		if msg == "" {
			msg = "run stalled: leases failing with no progress"
		}

		if err := o.runs.SetState(ctx, ctx.SQL, run.ID, models.RunFailed, msg); err == nil {
			_ = o.events.Append(ctx, ctx.SQL, run.ID, "monitor", "run.failed", "stalled: "+msg)
			_ = queue.Cleanup(ctx)
			delete(o.stall, run.ID)
			ctx.Logger.Errorf("fleet monitor: run %d failed (stalled): %s", run.ID, msg)
		}
	}
}

// Control applies pause/resume/kill. State changes are guarded in SQL by the
// state machine, so illegal or racing actions fail cleanly.
func (o *Orchestrator) Control(ctx *gofr.Context, runID int64, action string) (models.Run, error) {
	var to models.RunState

	switch action {
	case "pause":
		to = models.RunPaused
	case "resume":
		to = models.RunRunning
	case "kill":
		to = models.RunKilled
	default:
		return models.Run{}, fmt.Errorf("%w: %q", ErrUnknownAction, action)
	}

	if err := o.runs.SetState(ctx, ctx.SQL, runID, to, ""); err != nil {
		return models.Run{}, err
	}

	if err := o.events.Append(ctx, ctx.SQL, runID, "api", "run."+action, ""); err != nil {
		ctx.Logger.Errorf("run %d: audit write failed: %v", runID, err)
	}

	switch action {
	case "kill":
		o.cancel(runID)
	case "resume":
		// After a crash or failure there is no live runner — start one.
		if !o.isActive(runID) {
			run, err := o.runs.Get(ctx, ctx.SQL, runID)
			if err != nil {
				return models.Run{}, err
			}

			task, err := o.tasks.Get(ctx, ctx.SQL, run.TaskID)
			if err != nil {
				return models.Run{}, err
			}

			o.spawn(ctx.Container, task, runID)
		}
	}

	return o.runs.Get(ctx, ctx.SQL, runID)
}

// Sweep recovers orphans: runs marked 'running' in the control store with no
// live runner in this process (crashed process, or killed mid-batch).
// Registered as a GoFr cron job.
func (o *Orchestrator) Sweep(ctx *gofr.Context) {
	runs, err := o.runs.ListByState(ctx, ctx.SQL, models.RunRunning)
	if err != nil {
		ctx.Logger.Errorf("sweeper: %v", err)
		return
	}

	for _, run := range runs {
		if o.isActive(run.ID) {
			continue
		}

		task, err := o.tasks.Get(ctx, ctx.SQL, run.TaskID)
		if err != nil {
			ctx.Logger.Errorf("sweeper: run %d: %v", run.ID, err)
			continue
		}

		ctx.Logger.Infof("sweeper: recovering orphaned run %d (task %q) from cursor %q",
			run.ID, task.Name, run.LastCursor)

		if err := o.events.Append(ctx, ctx.SQL, run.ID, "sweeper", "run.recovered", ""); err != nil {
			ctx.Logger.Errorf("run %d: audit write failed: %v", run.ID, err)
		}

		o.spawn(ctx.Container, task, run.ID)
	}
}

// RetryResult summarizes a quarantine-retry pass.
type RetryResult struct {
	Attempted int `json:"attempted"`
	Resolved  int `json:"resolved"`
	StillBad  int `json:"still_bad"`
}

// RetryQuarantine re-applies the operation to each pending quarantined row.
// Rows that now succeed are marked resolved; rows that fail again stay pending.
func (o *Orchestrator) RetryQuarantine(ctx *gofr.Context, runID int64) (RetryResult, error) {
	run, err := o.runs.Get(ctx, ctx.SQL, runID)
	if err != nil {
		return RetryResult{}, err
	}

	task, err := o.tasks.Get(ctx, ctx.SQL, run.TaskID)
	if err != nil {
		return RetryResult{}, err
	}

	if err := (store.ConnectionStore{}).ResolveInto(ctx, ctx.SQL, &task); err != nil {
		return RetryResult{}, err
	}

	keys, err := o.quarantine.PendingKeys(ctx, ctx.SQL, runID)
	if err != nil {
		return RetryResult{}, err
	}

	target, err := engine.OpenTarget(batch.DialectFor(task.TargetDriver).DriverName(), task.TargetDSN)
	if err != nil {
		return RetryResult{}, fmt.Errorf("open target: %w", err)
	}
	defer target.Close()

	res := RetryResult{Attempted: len(keys)}

	for _, enc := range keys {
		key, err := batch.Decode(enc)
		if err != nil {
			res.StillBad++
			continue
		}

		if _, err := target.ExecContext(ctx, task.OperationSQL, key, key); err != nil {
			res.StillBad++
			continue
		}

		if err := o.quarantine.MarkResolved(ctx, ctx.SQL, runID, enc); err != nil {
			ctx.Logger.Errorf("run %d: mark resolved %s: %v", runID, enc, err)
		}

		res.Resolved++
	}

	if err := o.events.Append(ctx, ctx.SQL, runID, "api", "quarantine.retried",
		fmt.Sprintf("resolved %d of %d", res.Resolved, res.Attempted)); err != nil {
		ctx.Logger.Errorf("run %d: audit write failed: %v", runID, err)
	}

	return res, nil
}

// ScheduleTick starts a run for every recurring task that is due. Registered as
// a cron on the control plane; safe to run every few seconds.
func (o *Orchestrator) ScheduleTick(ctx *gofr.Context) {
	ids, err := o.tasks.DueScheduledIDs(ctx, ctx.SQL)
	if err != nil {
		ctx.Logger.Errorf("scheduler: %v", err)
		return
	}

	for _, id := range ids {
		if _, err := o.StartRun(ctx, id); err != nil {
			// ErrTaskBusy is an expected race (another replica just started it).
			if !errors.Is(err, ErrTaskBusy) {
				ctx.Logger.Errorf("scheduler: start task %d: %v", id, err)
			}

			continue
		}

		ctx.Logger.Infof("scheduler: started run for recurring task %d", id)
	}
}

// SetSpeed changes a run's throttle rate live (rows/sec, 0 = unlimited). It
// adjusts the running runner's token bucket immediately (solo mode) and
// persists the rate on the task so it survives reconnects and reloads.
func (o *Orchestrator) SetSpeed(ctx *gofr.Context, runID, rate int64) (models.Run, error) {
	if rate < 0 {
		rate = 0
	}

	run, err := o.runs.Get(ctx, ctx.SQL, runID)
	if err != nil {
		return models.Run{}, err
	}

	if err := o.tasks.SetRate(ctx, ctx.SQL, run.TaskID, int(rate)); err != nil {
		return models.Run{}, err
	}

	o.mu.Lock()
	if a, ok := o.active[runID]; ok && a.runner != nil {
		a.runner.SetRate(int(rate))
	}
	o.mu.Unlock()

	if err := o.events.Append(ctx, ctx.SQL, runID, "api", "run.speed", fmt.Sprintf("%d rows/sec", rate)); err != nil {
		ctx.Logger.Errorf("run %d: audit write failed: %v", runID, err)
	}

	return o.runs.Get(ctx, ctx.SQL, runID)
}

// Shutdown cancels all live runners (used on process exit).
func (o *Orchestrator) Shutdown() {
	o.mu.Lock()
	defer o.mu.Unlock()

	for _, a := range o.active {
		a.cancel()
	}
}

func (o *Orchestrator) spawn(c *container.Container, task models.Task, runID int64) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if _, ok := o.active[runID]; ok {
		return // already live in this process
	}

	runCtx, cancel := context.WithCancel(context.Background())

	runner := engine.NewRunner(c.SQL, c.Logger, task, runID)
	if o.hub != nil {
		runner.WithProgress(o.hub.Publish)
	}

	o.active[runID] = &activeRun{cancel: cancel, runner: runner}

	log := c.Logger
	runs := o.runs
	db := c.SQL

	go func() {
		defer func() {
			o.mu.Lock()
			delete(o.active, runID)
			o.mu.Unlock()
			cancel()

			// A panic in a driver/scan must not crash the process and take down
			// every other live run. Recover, mark this run failed, keep serving.
			if p := recover(); p != nil {
				log.Errorf("run %d: panic recovered: %v", runID, p)
				_ = runs.SetState(context.Background(), db, runID, models.RunFailed, fmt.Sprintf("panic: %v", p))
			}
		}()

		runner.Run(runCtx)
	}()
}

func (o *Orchestrator) isActive(runID int64) bool {
	o.mu.Lock()
	defer o.mu.Unlock()

	_, ok := o.active[runID]

	return ok
}

func (o *Orchestrator) cancel(runID int64) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if a, ok := o.active[runID]; ok {
		a.cancel()
	}
}
