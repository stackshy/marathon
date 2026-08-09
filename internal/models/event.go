package models

import "time"

// Event is one immutable audit-log entry for a run.
type Event struct {
	ID        int64     `json:"id"`
	RunID     int64     `json:"run_id"`
	Actor     string    `json:"actor"`
	Event     string    `json:"event"`
	Detail    string    `json:"detail,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}
