package engine

import (
	"context"
	"testing"
	"time"

	"marathon/internal/models"
	"marathon/internal/store"
)

// Exercises the recurring-task scheduler's "due" query through its states:
// never-run → due, active run → not due, finished but within interval → not
// due, interval elapsed → due again.
func TestIntegration_Scheduler(t *testing.T) {
	control, _ := openOrSkip(t)
	controlSchema(t, control)

	tasks := store.TaskStore{}
	runs := store.RunStore{}
	ctx := context.Background()

	task := &models.Task{
		Name: "recurring", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000, ScheduleSeconds: 1,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	due := func() []int64 {
		ids, err := tasks.DueScheduledIDs(ctx, control)
		if err != nil {
			t.Fatal(err)
		}
		return ids
	}

	// Never run → due.
	if got := due(); len(got) != 1 || got[0] != task.ID {
		t.Fatalf("never-run: due = %v, want [%d]", got, task.ID)
	}

	// Active run → not due.
	run, err := runs.Create(ctx, control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	if got := due(); len(got) != 0 {
		t.Fatalf("active run: due = %v, want []", got)
	}

	// Finished but within the 1s interval → still not due.
	if err := runs.SetState(ctx, control, run.ID, models.RunSucceeded, ""); err != nil {
		t.Fatal(err)
	}

	if got := due(); len(got) != 0 {
		t.Fatalf("just-finished: due = %v, want []", got)
	}

	// After the interval elapses → due again.
	time.Sleep(1100 * time.Millisecond)

	if got := due(); len(got) != 1 || got[0] != task.ID {
		t.Fatalf("interval elapsed: due = %v, want [%d]", got, task.ID)
	}
}
