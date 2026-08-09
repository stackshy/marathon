// Package throttle rate-limits row processing with a token bucket.
// Phase 3 replaces the in-process bucket with a Redis-shared one and adds
// the AIMD latency-feedback controller.
package throttle

import (
	"context"
	"sync"
	"time"
)

// Bucket is a token bucket where 1 token = 1 row. Rate 0 means unlimited.
type Bucket struct {
	mu     sync.Mutex
	rate   float64 // tokens per second
	tokens float64
	last   time.Time
}

func New(ratePerSec int) *Bucket {
	return &Bucket{
		rate:   float64(ratePerSec),
		tokens: float64(ratePerSec), // start full: first batch is never delayed
		last:   time.Now(),
	}
}

// SetRate changes the refill rate live (used by the dashboard speed slider).
func (b *Bucket) SetRate(ratePerSec int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.refillLocked()
	b.rate = float64(ratePerSec)
}

func (b *Bucket) refillLocked() {
	now := time.Now()
	elapsed := now.Sub(b.last).Seconds()
	b.last = now

	// Capacity is one second of burst, but never below a single batch so
	// batches larger than the rate can still make progress.
	b.tokens += elapsed * b.rate
	if b.tokens > b.rate {
		b.tokens = b.rate
	}
}

// Take blocks until n tokens are available or ctx is done.
func (b *Bucket) Take(ctx context.Context, n int) error {
	need := float64(n)

	for {
		b.mu.Lock()

		if b.rate <= 0 { // unlimited
			b.mu.Unlock()
			return nil
		}

		b.refillLocked()

		// Allow oversized batches: cap effective demand at one bucket.
		effective := need
		if effective > b.rate {
			effective = b.rate
		}

		if b.tokens >= effective {
			b.tokens -= effective
			b.mu.Unlock()

			return nil
		}

		missing := effective - b.tokens
		wait := time.Duration(missing / b.rate * float64(time.Second))
		b.mu.Unlock()

		if wait < time.Millisecond {
			wait = time.Millisecond
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}
