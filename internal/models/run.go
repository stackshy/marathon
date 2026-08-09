package models

import "time"

// RunState is the lifecycle state of a single execution of a Task.
type RunState string

const (
	RunQueued    RunState = "queued"
	RunRunning   RunState = "running"
	RunPaused    RunState = "paused"
	RunSucceeded RunState = "succeeded"
	RunFailed    RunState = "failed"
	RunKilled    RunState = "killed"
)

// Terminal reports whether the state is an end state.
// Note: failed is terminal for the runner but resumable via the API.
func (s RunState) Terminal() bool {
	return s == RunSucceeded || s == RunFailed || s == RunKilled
}

type Run struct {
	ID            int64      `json:"id"`
	TaskID        int64      `json:"task_id"`
	State         RunState   `json:"state"`
	RowsTotal     int64      `json:"rows_total"`     // -1 until counted
	RowsProcessed int64      `json:"rows_processed"` // cursor keys walked
	RowsAffected  int64      `json:"rows_affected"`  // rows the operation actually changed
	LastCursor    string     `json:"last_cursor"`
	Error         string     `json:"error,omitempty"`
	HeartbeatAt   *time.Time `json:"heartbeat_at,omitempty"`
	StartedAt     time.Time  `json:"started_at"`
	FinishedAt    *time.Time `json:"finished_at,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
}
