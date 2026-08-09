package models

import "time"

// Checkpoint is an append-only record: "everything up to Cursor is committed".
type Checkpoint struct {
	ID        int64     `json:"id"`
	RunID     int64     `json:"run_id"`
	Cursor    string    `json:"cursor"`
	BatchRows int       `json:"batch_rows"`
	CreatedAt time.Time `json:"created_at"`
}
