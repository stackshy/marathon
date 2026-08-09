package models

import "time"

// QuarantinedRow is a single row whose operation failed. It never kills the
// run; the operator inspects and retries it later.
type QuarantinedRow struct {
	ID         int64     `json:"id"`
	RunID      int64     `json:"run_id"`
	RowKey     string    `json:"row_key"`
	Error      string    `json:"error"`
	RetryState string    `json:"retry_state"` // pending | retried | resolved
	CreatedAt  time.Time `json:"created_at"`
}
