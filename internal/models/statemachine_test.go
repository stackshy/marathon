package models

import "testing"

// This table-driven test IS the lifecycle spec: every pair is asserted.
func TestCanTransition(t *testing.T) {
	states := []RunState{RunQueued, RunRunning, RunPaused, RunSucceeded, RunFailed, RunKilled}

	legal := map[RunState]map[RunState]bool{
		RunQueued:  {RunRunning: true, RunKilled: true},
		RunRunning: {RunPaused: true, RunSucceeded: true, RunFailed: true, RunKilled: true},
		RunPaused:  {RunRunning: true, RunKilled: true},
		RunFailed:  {RunRunning: true}, // resumable
	}

	for _, from := range states {
		for _, to := range states {
			want := legal[from][to]
			if got := CanTransition(from, to); got != want {
				t.Errorf("CanTransition(%s, %s) = %v, want %v", from, to, got, want)
			}

			err := Transition(from, to)
			if want && err != nil {
				t.Errorf("Transition(%s, %s) unexpected error: %v", from, to, err)
			}

			if !want && err == nil {
				t.Errorf("Transition(%s, %s) expected error, got nil", from, to)
			}
		}
	}
}

func TestAllowedInto(t *testing.T) {
	cases := map[RunState][]RunState{
		RunRunning:   {RunQueued, RunPaused, RunFailed},
		RunPaused:    {RunRunning},
		RunSucceeded: {RunRunning},
		RunFailed:    {RunRunning},
		RunKilled:    {RunQueued, RunRunning, RunPaused},
		RunQueued:    {},
	}

	for to, want := range cases {
		got := AllowedInto(to)
		if len(got) != len(want) {
			t.Errorf("AllowedInto(%s) = %v, want %v", to, got, want)
			continue
		}

		set := map[RunState]bool{}
		for _, s := range got {
			set[s] = true
		}

		for _, s := range want {
			if !set[s] {
				t.Errorf("AllowedInto(%s) missing %s (got %v)", to, s, got)
			}
		}
	}
}

func TestTerminal(t *testing.T) {
	terminal := map[RunState]bool{
		RunSucceeded: true,
		RunFailed:    true,
		RunKilled:    true,
	}

	for _, s := range []RunState{RunQueued, RunRunning, RunPaused, RunSucceeded, RunFailed, RunKilled} {
		if got := s.Terminal(); got != terminal[s] {
			t.Errorf("%s.Terminal() = %v, want %v", s, got, terminal[s])
		}
	}
}
