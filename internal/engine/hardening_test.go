package engine

import (
	"context"
	"errors"
	"sync"
	"testing"

	"marathon/internal/models"
	"marathon/internal/store"
)

// The partial unique index must allow only one active run per task, even under
// a burst of concurrent Create calls (the duplicate-run race).
func TestIntegration_OneActiveRunPerTask(t *testing.T) {
	control, _ := openOrSkip(t)
	controlSchema(t, control)

	task := &models.Task{
		Name: "dup-guard", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	const racers = 12
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		created  int
		rejected int
	)

	for range racers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := (store.RunStore{}).Create(context.Background(), control, task.ID)

			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				created++
			case errors.Is(err, store.ErrActiveRunExists):
				rejected++
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()

	if created != 1 {
		t.Errorf("created %d active runs, want exactly 1", created)
	}

	if rejected != racers-1 {
		t.Errorf("rejected %d, want %d", rejected, racers-1)
	}

	// Confirm the DB agrees: exactly one active run.
	var active int
	control.QueryRow(`SELECT count(*) FROM runs WHERE task_id=$1 AND state IN ('queued','running','paused')`, task.ID).Scan(&active)
	if active != 1 {
		t.Errorf("db shows %d active runs, want 1", active)
	}
}

// A run's operation is available for a new run only once the previous one is
// terminal — after which Create succeeds again.
func TestIntegration_ActiveRunFreesOnTerminal(t *testing.T) {
	control, _ := openOrSkip(t)
	controlSchema(t, control)

	task := &models.Task{
		Name: "free-on-terminal", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	runs := store.RunStore{}
	ctx := context.Background()

	r1, err := runs.Create(ctx, control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := runs.Create(ctx, control, task.ID); !errors.Is(err, store.ErrActiveRunExists) {
		t.Fatalf("second Create = %v, want ErrActiveRunExists", err)
	}

	// Finish the first run; a new one may now start.
	if err := runs.SetState(ctx, control, r1.ID, models.RunSucceeded, ""); err != nil {
		t.Fatal(err)
	}

	if _, err := runs.Create(ctx, control, task.ID); err != nil {
		t.Fatalf("Create after terminal = %v, want success", err)
	}
}
