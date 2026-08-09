package models

import (
	"errors"
	"fmt"
)

// ErrInvalidTransition is returned when a control action is not legal from
// the run's current state.
var ErrInvalidTransition = errors.New("invalid run state transition")

// transitions is the single source of truth for the run lifecycle.
//
//	queued  → running | killed
//	running → paused | succeeded | failed | killed
//	paused  → running | killed
//	failed  → running   (resume after failure — checkpoints make this safe)
//	succeeded, killed → (terminal)
var transitions = map[RunState]map[RunState]bool{
	RunQueued: {
		RunRunning: true,
		RunKilled:  true,
	},
	RunRunning: {
		RunPaused:    true,
		RunSucceeded: true,
		RunFailed:    true,
		RunKilled:    true,
	},
	RunPaused: {
		RunRunning: true,
		RunKilled:  true,
	},
	RunFailed: {
		RunRunning: true,
	},
}

// CanTransition reports whether from → to is a legal lifecycle move.
func CanTransition(from, to RunState) bool {
	return transitions[from][to]
}

// AllowedInto lists every state from which `to` may be entered. Stores use
// this to guard transitions at the SQL level (UPDATE ... WHERE state IN ...),
// which makes concurrent control actions race-safe.
func AllowedInto(to RunState) []RunState {
	var froms []RunState

	for from, tos := range transitions {
		if tos[to] {
			froms = append(froms, from)
		}
	}

	return froms
}

// Transition validates a move and returns a descriptive error when illegal.
func Transition(from, to RunState) error {
	if !CanTransition(from, to) {
		return fmt.Errorf("%w: %s → %s", ErrInvalidTransition, from, to)
	}

	return nil
}
