package engine

import (
	"context"
	"testing"

	"marathon/internal/models"
	"marathon/internal/store"
)

func TestAdaptiveCeiling(t *testing.T) {
	if got := adaptiveCeiling(8000); got != 8000 {
		t.Errorf("adaptiveCeiling(8000) = %v, want 8000", got)
	}

	if got := adaptiveCeiling(0); got != adaptiveDefaultCeiling {
		t.Errorf("adaptiveCeiling(0) = %v, want default %d", got, adaptiveDefaultCeiling)
	}
}

// An adaptive run completes correctly against a healthy DB — the feedback loop
// must never break correctness (every row applied exactly once).
func TestIntegration_AdaptiveRunCompletes(t *testing.T) {
	control, target := openOrSkip(t)
	controlSchema(t, control)

	const n = 10000
	seedTarget(t, target, "items", n, "")

	task := &models.Task{
		Name: "adaptive-ok", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000,
		RatePerSec: 20000, Adaptive: true,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	run, err := (store.RunStore{}).Create(context.Background(), control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	r := NewRunner(control, nopLogger{}, *task, run.ID)
	if r.adaptive == nil {
		t.Fatal("adaptive controller should be set for an adaptive task")
	}

	r.Run(context.Background())

	assertState(t, control, run.ID, models.RunSucceeded)
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied <> 1", 0, "rows not applied exactly once")
}

// Under injected latency the controller backs the rate off well below its
// ceiling — the point of the auto-throttle.
func TestIntegration_AdaptiveBacksOffUnderLatency(t *testing.T) {
	control, target := openOrSkip(t)
	controlSchema(t, control)

	const n = 4000
	seedTarget(t, target, "items", n, "")

	// Make each probe take ~80ms (> the 50ms high watermark) so every sample
	// tells the controller to decrease.
	orig := probeQuery
	probeQuery = "SELECT 1 FROM pg_sleep(0.08)"
	defer func() { probeQuery = orig }()

	const ceiling = 20000
	task := &models.Task{
		Name: "adaptive-backoff", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: 500,
		RatePerSec: ceiling, Adaptive: true,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	run, err := (store.RunStore{}).Create(context.Background(), control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	r := NewRunner(control, nopLogger{}, *task, run.ID)
	r.Run(context.Background())

	assertState(t, control, run.ID, models.RunSucceeded)

	// The controller should have driven the rate far below the ceiling in
	// response to the sustained high latency.
	if got := r.adaptive.Rate(); got >= ceiling {
		t.Errorf("adaptive rate = %.0f, expected well below ceiling %d after sustained latency", got, ceiling)
	}

	// Correctness is unaffected by throttling.
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied <> 1", 0, "rows not applied exactly once")
}
