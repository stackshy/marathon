// Package coord is the coordination layer: it hands out disjoint slices of a
// run's key space to workers as *leases*, tracks worker liveness via
// heartbeats, and requeues the leases of workers that die. It is backed by
// Redis so any number of worker processes can share one run.
//
// Reliability model: a lease moves pending → processing when claimed and is
// removed only when its range is fully committed. If the owning worker dies,
// its heartbeat goes stale and the reaper moves the lease back to pending for
// another worker. Because operations are idempotent, reprocessing a requeued
// range is safe (at-least-once per lease).
package coord

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

// Lease is a half-open-inclusive slice of the cursor space: [Lo, Hi].
type Lease struct {
	Lo int64
	Hi int64
}

func (l Lease) encode() string { return fmt.Sprintf("%d:%d", l.Lo, l.Hi) }

func decodeLease(s string) (Lease, error) {
	lo, hi, ok := strings.Cut(s, ":")
	if !ok {
		return Lease{}, fmt.Errorf("bad lease %q", s)
	}

	l, err := strconv.ParseInt(lo, 10, 64)
	if err != nil {
		return Lease{}, err
	}

	h, err := strconv.ParseInt(hi, 10, 64)
	if err != nil {
		return Lease{}, err
	}

	return Lease{Lo: l, Hi: h}, nil
}

// Queue is the Redis-backed lease broker for a single run.
type Queue struct {
	rdb   *redis.Client
	runID int64
}

func NewQueue(rdb *redis.Client, runID int64) *Queue {
	return &Queue{rdb: rdb, runID: runID}
}

func (q *Queue) key(suffix string) string {
	return fmt.Sprintf("mara:run:%d:%s", q.runID, suffix)
}

// enqueueChunk bounds how many RPUSH commands go in one pipeline, so publishing
// a large lease set doesn't build one huge Redis transaction.
const enqueueChunk = 1000

// Enqueue publishes all leases for the run and seals it (no more will be added).
// Sealing lets workers distinguish "queue momentarily empty" from "run done".
// Leases are pushed in chunks to keep each Redis round-trip bounded.
func (q *Queue) Enqueue(ctx context.Context, leases []Lease) error {
	for start := 0; start < len(leases); start += enqueueChunk {
		end := start + enqueueChunk
		if end > len(leases) {
			end = len(leases)
		}

		pipe := q.rdb.Pipeline()
		for _, l := range leases[start:end] {
			pipe.RPush(ctx, q.key("pending"), l.encode())
		}

		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("enqueue leases: %w", err)
		}
	}

	// Seal only after every lease is enqueued, so a worker never sees an empty
	// pending list as "drained" mid-publish.
	if err := q.rdb.Set(ctx, q.key("sealed"), "1", 0).Err(); err != nil {
		return fmt.Errorf("seal queue: %w", err)
	}

	return nil
}

// Claim atomically moves one lease from pending to processing and records the
// first heartbeat. Returns ok=false when nothing is currently pending.
func (q *Queue) Claim(ctx context.Context, nowMillis int64) (Lease, bool, error) {
	v, err := q.rdb.LMove(ctx, q.key("pending"), q.key("processing"), "RIGHT", "LEFT").Result()
	if err == redis.Nil {
		return Lease{}, false, nil
	}

	if err != nil {
		return Lease{}, false, fmt.Errorf("claim lease: %w", err)
	}

	if err := q.rdb.ZAdd(ctx, q.key("hb"), redis.Z{Score: float64(nowMillis), Member: v}).Err(); err != nil {
		return Lease{}, false, fmt.Errorf("record heartbeat: %w", err)
	}

	l, err := decodeLease(v)

	return l, true, err
}

// Heartbeat refreshes liveness for a lease the caller is still processing.
func (q *Queue) Heartbeat(ctx context.Context, l Lease, nowMillis int64) error {
	return q.rdb.ZAdd(ctx, q.key("hb"), redis.Z{Score: float64(nowMillis), Member: l.encode()}).Err()
}

// Complete finalizes a lease: removes it from processing and drops its
// heartbeat. The done counter powers progress/exit accounting.
func (q *Queue) Complete(ctx context.Context, l Lease) error {
	pipe := q.rdb.TxPipeline()
	pipe.LRem(ctx, q.key("processing"), 1, l.encode())
	pipe.ZRem(ctx, q.key("hb"), l.encode())
	pipe.Incr(ctx, q.key("done"))

	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("complete lease: %w", err)
	}

	return nil
}

// Requeue returns a lease to pending after the owning worker failed to process
// it (e.g. target unreachable), and bumps the failure counter. Another worker
// will retry it; the monitor uses the failure counter to detect a run that is
// failing with no forward progress.
func (q *Queue) Requeue(ctx context.Context, l Lease) error {
	pipe := q.rdb.TxPipeline()
	pipe.LRem(ctx, q.key("processing"), 1, l.encode())
	pipe.RPush(ctx, q.key("pending"), l.encode())
	pipe.ZRem(ctx, q.key("hb"), l.encode())
	pipe.Incr(ctx, q.key("fail"))

	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("requeue failed lease: %w", err)
	}

	return nil
}

// Fails returns the cumulative lease-failure count for the run.
func (q *Queue) Fails(ctx context.Context) (int64, error) {
	n, err := q.rdb.Get(ctx, q.key("fail")).Int64()
	if err == redis.Nil {
		return 0, nil
	}

	return n, err
}

// Reap requeues leases whose heartbeat is older than the cutoff — the
// signature move of dead-worker recovery. Returns how many were requeued.
func (q *Queue) Reap(ctx context.Context, cutoffMillis int64) (int, error) {
	stale, err := q.rdb.ZRangeByScore(ctx, q.key("hb"), &redis.ZRangeBy{
		Min: "0", Max: strconv.FormatInt(cutoffMillis, 10),
	}).Result()
	if err != nil {
		return 0, fmt.Errorf("scan stale heartbeats: %w", err)
	}

	n := 0

	for _, v := range stale {
		pipe := q.rdb.TxPipeline()
		pipe.LRem(ctx, q.key("processing"), 1, v)
		pipe.RPush(ctx, q.key("pending"), v)
		pipe.ZRem(ctx, q.key("hb"), v)

		if _, err := pipe.Exec(ctx); err != nil {
			return n, fmt.Errorf("requeue stale lease %q: %w", v, err)
		}

		n++
	}

	return n, nil
}

// Drained reports whether the run is finished: sealed, with nothing pending
// and nothing in flight.
func (q *Queue) Drained(ctx context.Context) (bool, error) {
	sealed, err := q.rdb.Exists(ctx, q.key("sealed")).Result()
	if err != nil {
		return false, err
	}

	if sealed == 0 {
		return false, nil
	}

	pending, err := q.rdb.LLen(ctx, q.key("pending")).Result()
	if err != nil {
		return false, err
	}

	processing, err := q.rdb.LLen(ctx, q.key("processing")).Result()
	if err != nil {
		return false, err
	}

	return pending == 0 && processing == 0, nil
}

// Cleanup removes all Redis state for the run.
func (q *Queue) Cleanup(ctx context.Context) error {
	return q.rdb.Del(ctx,
		q.key("pending"), q.key("processing"), q.key("hb"),
		q.key("sealed"), q.key("done"), q.key("fail"),
	).Err()
}

// MaxLeases caps how many leases a single run is split into, regardless of how
// large or sparse the key space is. This bounds memory and the Redis enqueue
// fan-out; each lease just covers a wider id range (workers sub-batch within).
const MaxLeases = 100_000

// PlanLeases divides [minID, maxID] into at most MaxLeases leases. It widens the
// stride when the key space is huge or sparse (e.g. snowflake ids up to 10^18)
// and is overflow-safe near math.MaxInt64, so it can never build billions of
// leases or spin forever.
func PlanLeases(minID, maxID, stride int64) []Lease {
	if maxID < minID {
		return nil
	}

	if stride <= 0 {
		stride = 1
	}

	// Widen the stride so the lease count can't exceed MaxLeases. float64 avoids
	// int64 overflow on very wide spans; the hard loop cap below is the backstop.
	spanF := float64(maxID) - float64(minID) + 1
	if spanF/float64(stride) > float64(MaxLeases) {
		stride = int64(spanF/float64(MaxLeases)) + 1
	}

	leases := make([]Lease, 0, MaxLeases+1)

	for lo := minID; len(leases) <= MaxLeases; {
		hi := lo + stride - 1
		if hi < lo || hi > maxID { // overflow (wrapped) or past the end
			hi = maxID
		}

		leases = append(leases, Lease{Lo: lo, Hi: hi})

		if hi >= maxID {
			break // full coverage reached
		}

		lo = hi + 1
	}

	return leases
}
