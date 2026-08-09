package coord

import "testing"

func TestPlanLeases(t *testing.T) {
	got := PlanLeases(1, 10, 4)
	want := []Lease{{1, 4}, {5, 8}, {9, 10}}

	if len(got) != len(want) {
		t.Fatalf("PlanLeases = %v, want %v", got, want)
	}

	for i := range want {
		if got[i] != want[i] {
			t.Errorf("lease %d = %v, want %v", i, got[i], want[i])
		}
	}

	// A stride larger than the range yields a single covering lease.
	single := PlanLeases(1, 5, 100)
	if len(single) != 1 || single[0] != (Lease{1, 5}) {
		t.Errorf("single lease = %v, want [{1 5}]", single)
	}

	// Exact multiple: no ragged tail.
	exact := PlanLeases(1, 8, 4)
	if len(exact) != 2 || exact[1] != (Lease{5, 8}) {
		t.Errorf("exact = %v, want [{1 4} {5 8}]", exact)
	}
}

func TestPlanLeasesBounded(t *testing.T) {
	// A huge/sparse key space with a tiny stride must NOT produce billions of
	// leases or hang — the count is capped and coverage is complete.
	got := PlanLeases(1, 1_000_000_000_000, 1000)
	if len(got) > MaxLeases+1 {
		t.Fatalf("lease count = %d, want <= %d", len(got), MaxLeases+1)
	}

	if got[0].Lo != 1 {
		t.Errorf("first lease Lo = %d, want 1", got[0].Lo)
	}

	if last := got[len(got)-1]; last.Hi != 1_000_000_000_000 {
		t.Errorf("last lease Hi = %d, want full coverage to 10^12", last.Hi)
	}

	// No gaps or overlaps across the whole plan.
	for i := 1; i < len(got); i++ {
		if got[i].Lo != got[i-1].Hi+1 {
			t.Fatalf("gap/overlap at %d: prev.Hi=%d cur.Lo=%d", i, got[i-1].Hi, got[i].Lo)
		}
	}
}

func TestPlanLeasesOverflowSafe(t *testing.T) {
	// Near math.MaxInt64 the stride addition would overflow; must terminate.
	const maxInt64 = int64(9223372036854775807)
	got := PlanLeases(maxInt64-10, maxInt64, 4)
	if len(got) == 0 || len(got) > MaxLeases+1 {
		t.Fatalf("overflow plan len = %d", len(got))
	}

	if got[len(got)-1].Hi != maxInt64 {
		t.Errorf("last Hi = %d, want %d", got[len(got)-1].Hi, maxInt64)
	}
}

func TestLeaseRoundTrip(t *testing.T) {
	l := Lease{Lo: 42, Hi: 1337}

	got, err := decodeLease(l.encode())
	if err != nil {
		t.Fatal(err)
	}

	if got != l {
		t.Errorf("round trip = %v, want %v", got, l)
	}

	if _, err := decodeLease("garbage"); err == nil {
		t.Error("decodeLease(garbage) should fail")
	}
}
