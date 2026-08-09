package engine

import (
	"context"
	"database/sql"
	"time"

	"marathon/internal/engine/throttle"
)

// adaptiveDefaultCeiling bounds an adaptive run whose task has no explicit rate
// (rate_per_sec == 0). Without a ceiling the controller would ramp unbounded.
const adaptiveDefaultCeiling = 50_000

// probeInterval limits how often we sample target latency — at most once per
// this window — so a fast batch loop doesn't flood the DB with probes.
const probeInterval = 250 * time.Millisecond

// adaptiveCeiling turns a task rate into the controller's upper bound: the
// task's rate when set, otherwise a sane default.
func adaptiveCeiling(taskRate int) float64 {
	if taskRate > 0 {
		return float64(taskRate)
	}

	return adaptiveDefaultCeiling
}

// newAdaptive builds an AIMD controller starting at the ceiling and ramping
// within [min, ceiling] based on observed target latency.
func newAdaptive(taskRate int) *throttle.AIMD {
	ceiling := adaptiveCeiling(taskRate)

	return throttle.NewAIMD(throttle.AIMDConfig{
		Start:   ceiling, // begin optimistic; back off on the first painful sample
		Ceiling: ceiling,
	})
}

// probeQuery is the round-trip used to sample target latency. A test seam lets
// integration tests substitute a deliberately slow query to exercise back-off.
var probeQuery = "SELECT 1"

// probeLatency times a trivial round-trip to the target. This is the health
// signal the controller reacts to: when the DB is loaded, even `SELECT 1` slows.
func probeLatency(ctx context.Context, db *sql.DB) time.Duration {
	start := time.Now()

	if err := db.QueryRowContext(ctx, probeQuery).Scan(new(int)); err != nil {
		// A failed/slow probe is itself a strong "back off" signal.
		return time.Second
	}

	return time.Since(start)
}
