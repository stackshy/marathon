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
