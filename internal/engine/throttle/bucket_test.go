package throttle

import (
	"context"
	"testing"
	"time"
)

func TestUnlimitedNeverBlocks(t *testing.T) {
	b := New(0)

	start := time.Now()
	for range 100 {
		if err := b.Take(context.Background(), 1_000_000); err != nil {
			t.Fatal(err)
		}
	}

	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Errorf("unlimited bucket blocked for %v", elapsed)
	}
}

func TestRatePacing(t *testing.T) {
	// Rate 200/s, bucket starts full (200). Five takes of 100:
	// two immediate, then 0.5s each → total ≈ 1.5s.
	b := New(200)

	start := time.Now()
	for range 5 {
		if err := b.Take(context.Background(), 100); err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(start)

	if elapsed < 1200*time.Millisecond || elapsed > 2200*time.Millisecond {
		t.Errorf("5 takes of 100 at rate 200 took %v, want ~1.5s", elapsed)
	}
}

func TestOversizedBatchStillProgresses(t *testing.T) {
	// Batch (500) larger than rate (100): demand is capped at one bucket,
	// so each take waits at most ~1s instead of forever.
	b := New(100)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	for range 2 {
		if err := b.Take(ctx, 500); err != nil {
			t.Fatalf("oversized batch blocked: %v", err)
		}
	}
}

func TestTakeHonorsContext(t *testing.T) {
	b := New(1) // 1 row/sec: second take must wait ~1s

	if err := b.Take(context.Background(), 1); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	if err := b.Take(ctx, 1); err == nil {
		t.Error("Take should fail when context expires while waiting")
	}
}

func TestSetRateTakesEffect(t *testing.T) {
	b := New(1)
	if err := b.Take(context.Background(), 1); err != nil { // drain
		t.Fatal(err)
	}

	b.SetRate(100_000)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	start := time.Now()
	if err := b.Take(ctx, 1000); err != nil {
		t.Fatalf("after SetRate: %v", err)
	}

	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Errorf("take after rate increase took %v", elapsed)
	}
}
