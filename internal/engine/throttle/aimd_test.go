package throttle

import (
	"testing"
	"time"
)

func TestAIMD_BacksOffOnLatencySpike(t *testing.T) {
	a := NewAIMD(AIMDConfig{
		Start: 10_000, Min: 100, Ceiling: 20_000,
		Increase: 1_000, Decrease: 0.5,
		High: 50 * time.Millisecond, Low: 20 * time.Millisecond,
	})

	// One bad sample halves the rate.
	got := a.Observe(80 * time.Millisecond)
	if got != 5_000 {
		t.Errorf("after spike rate = %.0f, want 5000", got)
	}

	// Sustained pain keeps halving (multiplicative decrease).
	a.Observe(80 * time.Millisecond)
	if a.Rate() != 2_500 {
		t.Errorf("after second spike rate = %.0f, want 2500", a.Rate())
	}
}

func TestAIMD_RecoversGradually(t *testing.T) {
	a := NewAIMD(AIMDConfig{
		Start: 1_000, Min: 100, Ceiling: 20_000,
		Increase: 1_000, Decrease: 0.5,
		High: 50 * time.Millisecond, Low: 20 * time.Millisecond,
	})

	// Healthy samples add a fixed step each — linear, not explosive, growth.
	for i := 1; i <= 3; i++ {
		a.Observe(5 * time.Millisecond)
		want := float64(1_000 + i*1_000)
		if a.Rate() != want {
			t.Errorf("recovery step %d: rate = %.0f, want %.0f", i, a.Rate(), want)
		}
	}
}

func TestAIMD_HoldsInHealthyBand(t *testing.T) {
	a := NewAIMD(AIMDConfig{
		Start: 5_000, Min: 100, Ceiling: 20_000,
		High: 50 * time.Millisecond, Low: 20 * time.Millisecond,
	})

	// Between low and high watermarks: no change (prevents oscillation).
	a.Observe(35 * time.Millisecond)
	if a.Rate() != 5_000 {
		t.Errorf("in-band rate = %.0f, want 5000 (held)", a.Rate())
	}
}

func TestAIMD_RespectsCeilingAndFloor(t *testing.T) {
	a := NewAIMD(AIMDConfig{
		Start: 19_500, Min: 100, Ceiling: 20_000, Increase: 1_000,
		High: 50 * time.Millisecond, Low: 20 * time.Millisecond,
	})

	a.Observe(5 * time.Millisecond) // would go to 20500, clamps to ceiling
	if a.Rate() != 20_000 {
		t.Errorf("rate = %.0f, want clamped to ceiling 20000", a.Rate())
	}

	// Drive it down repeatedly; must not fall below min.
	for range 20 {
		a.Observe(200 * time.Millisecond)
	}
	if a.Rate() != 100 {
		t.Errorf("rate = %.0f, want clamped to floor 100", a.Rate())
	}
}

func TestAIMD_SetCeilingPullsRateDown(t *testing.T) {
	a := NewAIMD(AIMDConfig{Start: 15_000, Min: 100, Ceiling: 20_000})

	a.SetCeiling(5_000)
	if a.Rate() != 5_000 {
		t.Errorf("after lowering ceiling rate = %.0f, want 5000", a.Rate())
	}
}
