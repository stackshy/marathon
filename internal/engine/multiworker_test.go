package engine

import (
	"context"
	"database/sql"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"marathon/internal/coord"
	"marathon/internal/models"
	"marathon/internal/store"
)

func redisOrSkip(t *testing.T) *redis.Client {
	t.Helper()

	addr := os.Getenv("MARATHON_TEST_REDIS")
	if addr == "" {
		addr = "localhost:6380"
	}

	rdb := redis.NewClient(&redis.Options{Addr: addr})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if rdb.Ping(ctx).Err() != nil {
		t.Skip("redis not reachable; run `make up`")
	}

	return rdb
}

// setupLeaseRun seeds a target table, creates a task+run, plans leases over the
// id space, and enqueues them. Returns the queue and run id.
func setupLeaseRun(t *testing.T, control, target *sql.DB, rdb *redis.Client, n int, stride int64) (*coord.Queue, int64, *models.Task) {
	t.Helper()

	controlSchema(t, control)
	seedTarget(t, target, "items", n, "")

	task := &models.Task{
		Name: "multiworker", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000, RatePerSec: 0,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	run, err := (store.RunStore{}).Create(context.Background(), control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	if err := (store.RunStore{}).SetTotal(context.Background(), control, run.ID, int64(n)); err != nil {
		t.Fatal(err)
	}

	q := coord.NewQueue(rdb, run.ID)
	if err := q.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}

	if err := q.Enqueue(context.Background(), coord.PlanLeases(1, int64(n), stride)); err != nil {
		t.Fatal(err)
	}

	return q, run.ID, task
}

func TestIntegration_MultiWorker_ExactlyOnce(t *testing.T) {
	control, target := openOrSkip(t)
	rdb := redisOrSkip(t)

	const n = 20000
	q, runID, task := setupLeaseRun(t, control, target, rdb, n, 2000)
	defer q.Cleanup(context.Background())

	// Three workers share the run.
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			w := NewLeaseWorker(workerID(id), control, nopLogger{}, q, *task, runID)
			if err := w.Run(context.Background()); err != nil {
				t.Errorf("worker %d: %v", id, err)
			}
		}(i)
	}
	wg.Wait()

	// No chaos → every row applied exactly once, run counters exact.
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied <> 1", 0, "rows not applied exactly once")

	var processed int64
	control.QueryRow(`SELECT rows_processed FROM runs WHERE id=$1`, runID).Scan(&processed)
	if processed != n {
		t.Errorf("rows_processed = %d, want %d", processed, n)
	}

	drained, _ := q.Drained(context.Background())
	if !drained {
		t.Error("queue not drained after all workers finished")
	}
}

func TestIntegration_MultiWorker_Chaos(t *testing.T) {
	control, target := openOrSkip(t)
	rdb := redisOrSkip(t)

	const n = 40000
	q, runID, task := setupLeaseRun(t, control, target, rdb, n, 2000)
	defer q.Cleanup(context.Background())

	rootCtx, cancelAll := context.WithCancel(context.Background())
	defer cancelAll()

	// Reaper: requeue leases whose worker stopped heartbeating.
	go func() {
		for {
			select {
			case <-rootCtx.Done():
				return
			case <-time.After(300 * time.Millisecond):
				if _, err := q.Reap(rootCtx, nowMillis()-1000); err != nil {
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup

	// Two durable workers that run to completion.
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			w := NewLeaseWorker(workerID(id), control, nopLogger{}, q, *task, runID)
			_ = w.Run(rootCtx)
		}(i)
	}

	// A doomed worker: killed shortly after it starts claiming leases,
	// simulating a crashed node with an in-flight lease.
	doomedCtx, killDoomed := context.WithCancel(rootCtx)
	wg.Add(1)
	go func() {
		defer wg.Done()
		w := NewLeaseWorker("doomed", control, nopLogger{}, q, *task, runID)
		_ = w.Run(doomedCtx)
	}()

	time.Sleep(150 * time.Millisecond)
	killDoomed() // crash it mid-run

	// Wait for the durable workers to drain the queue (including the reaped lease).
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("workers did not finish within 30s")
	}

	drained, _ := q.Drained(context.Background())
	if !drained {
		t.Fatal("queue not drained after chaos")
	}

	// Invariants after a mid-run worker death:
	//   * no row missed        → applied >= 1 everywhere
	//   * dupes bounded         → applied <= 2 (only the reaped lease reprocesses)
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied < 1", 0, "rows missed after chaos")
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied > 2", 0, "rows applied too many times after chaos")

	// At least every row is covered.
	assertCount(t, target, "SELECT count(*) FROM items", n, "total rows")
}

func workerID(i int) string {
	return "w" + string(rune('0'+i))
}
