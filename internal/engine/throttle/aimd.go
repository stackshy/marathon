package throttle

import "time"

// AIMD is an additive-increase / multiplicative-decrease rate controller,
// the same feedback law TCP uses for congestion control. It watches the target
// database's query latency and steers the token-bucket rate so MARATHON stays
// polite to production: back off hard when the DB hurts, recover gently when
// it's healthy.
type AIMD struct {
	rate    float64 // current rows/sec
	min     float64 // never throttle below this (keeps making progress)
	ceiling float64 // operator-set upper bound (the dashboard slider)

	increase float64       // additive step per healthy observation
	decrease float64       // multiplicative factor on an unhealthy observation
	high     time.Duration // latency at/above which we back off
	low      time.Duration // latency at/below which we speed up
}

// AIMDConfig configures a controller. Zero fields fall back to sane defaults.
type AIMDConfig struct {
	Start    float64
	Min      float64
	Ceiling  float64
	Increase float64
	Decrease float64
	High     time.Duration
	Low      time.Duration
}

func NewAIMD(cfg AIMDConfig) *AIMD {
	def := func(v, d float64) float64 {
		if v <= 0 {
			return d
		}
		return v
	}

	ceiling := def(cfg.Ceiling, 50_000)
	a := &AIMD{
		ceiling:  ceiling,
		min:      def(cfg.Min, 100),
		increase: def(cfg.Increase, ceiling*0.1),
		decrease: def(cfg.Decrease, 0.5),
		high:     cfg.High,
		low:      cfg.Low,
	}

	if a.high == 0 {
		a.high = 50 * time.Millisecond
	}

	if a.low == 0 {
		a.low = 20 * time.Millisecond
	}

	a.rate = def(cfg.Start, a.min)
	a.clamp()

	return a
}

// Observe updates the rate from one latency sample and returns the new rate.
//
//	latency >= high  → multiplicative decrease (rate *= decrease)
//	latency <= low   → additive increase       (rate += increase)
//	in between       → hold (avoids oscillation in the healthy band)
func (a *AIMD) Observe(latency time.Duration) float64 {
	switch {
	case latency >= a.high:
		a.rate *= a.decrease
	case latency <= a.low:
		a.rate += a.increase
	}

	a.clamp()

	return a.rate
}

// SetCeiling changes the operator-set upper bound live (speed slider). The
// current rate is pulled down immediately if it now exceeds the ceiling.
func (a *AIMD) SetCeiling(ceiling float64) {
	if ceiling < a.min {
		ceiling = a.min
	}

	a.ceiling = ceiling
	a.clamp()
}

// Rate reports the current rate without taking a new sample.
func (a *AIMD) Rate() float64 { return a.rate }

func (a *AIMD) clamp() {
	if a.rate > a.ceiling {
		a.rate = a.ceiling
	}

	if a.rate < a.min {
		a.rate = a.min
	}
}
