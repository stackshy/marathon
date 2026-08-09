package engine

import (
	"context"
	"testing"

	"marathon/internal/models"
	"marathon/internal/store"
)

// Proves a fleet worker adopts a live rate change: refreshRate re-reads the
// task's rate and updates the worker between leases, so the dashboard speed
// slider reaches already-running workers.
func TestIntegration_FleetLiveSpeed(t *testing.T) {
	control, _ := openOrSkip(t)
	controlSchema(t, control)

	task := &models.Task{
		Name: "fleet-speed", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000, RatePerSec: 1000,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	w := NewLeaseWorker("w0", control, nopLogger{}, nil, *task, 1)
	if w.lastRate != 1000 {
		t.Fatalf("initial lastRate = %d, want 1000", w.lastRate)
	}

	// Operator drags the slider → the task rate changes in the control store.
	if err := (store.TaskStore{}).SetRate(context.Background(), control, task.ID, 5000); err != nil {
		t.Fatal(err)
	}

	// Between leases the worker refreshes and adopts the new rate.
	w.refreshRate(context.Background())
	if w.lastRate != 5000 {
		t.Errorf("after refresh lastRate = %d, want 5000", w.lastRate)
	}

	// A further change to unthrottled (0) is also picked up.
	if err := (store.TaskStore{}).SetRate(context.Background(), control, task.ID, 0); err != nil {
		t.Fatal(err)
	}

	w.refreshRate(context.Background())
	if w.lastRate != 0 {
		t.Errorf("after refresh lastRate = %d, want 0 (unthrottled)", w.lastRate)
	}
}
