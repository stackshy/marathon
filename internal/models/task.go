package models

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"marathon/internal/engine/batch"
)

// OperationType selects how a batch is applied.
const (
	// OpSQL applies a range UPDATE/DELETE template on the target itself.
	OpSQL = "sql"
	// OpHTTP posts each batch's rows to the customer's own service, so the
	// business logic can live in any language. This is what makes MARATHON
	// usable across stacks, not just from SQL.
	OpHTTP = "http"
)

// Task is a reusable definition of a data operation: where the rows live,
// how to walk them (cursor), and what to do to each batch.
type Task struct {
	ID            int64     `json:"id"`
	Name          string    `json:"name"`
	ConnectionID  *int64    `json:"connection_id"` // when set, driver+DSN come from a saved connection
	TargetDriver  string    `json:"target_driver"` // "postgres" (default) or "mysql"
	TargetDSN     string    `json:"target_dsn"`
	SourceTable   string    `json:"source_table"`
	CursorColumn  string    `json:"cursor_column"`
	RowFilter     string    `json:"row_filter"`
	BatchSize     int       `json:"batch_size"`
	OperationType string    `json:"operation_type"`
	OperationSQL  string    `json:"operation_sql"`
	OperationURL  string    `json:"operation_url"`
	RatePerSec    int       `json:"rate_per_sec"`
	// Adaptive enables the AIMD auto-throttle: the worker watches the target
	// database's latency and adjusts the rate automatically, backing off when
	// the DB is under load. rate_per_sec then acts as the ceiling.
	Adaptive bool `json:"adaptive"`
	// ScheduleSeconds > 0 makes the task recurring: the scheduler starts a new
	// run every N seconds (skipping ticks while a run is still active). 0 = manual.
	ScheduleSeconds int       `json:"schedule_seconds"`
	CreatedAt       time.Time `json:"created_at"`
}

const (
	defaultBatchSize = 1000
	maxBatchSize     = 100_000
)

var (
	errNameRequired     = errors.New("name is required")
	errDSNRequired      = errors.New("target_dsn is required")
	errOperationBounds  = errors.New("operation_sql must reference $1 (batch low bound) and $2 (batch high bound)")
	errOperationBoundsMySQL = errors.New("operation_sql must reference two ? placeholders (batch low and high bounds)")
	errNegativeRate     = errors.New("rate_per_sec must be >= 0 (0 = unlimited)")
	errBatchSizeTooBig  = fmt.Errorf("batch_size must be <= %d", maxBatchSize)
	errOperationMissing = errors.New("operation_sql is required")
	errCallbackMissing  = errors.New("operation_url is required for http operations")
	errCallbackScheme   = errors.New("operation_url must be an http:// or https:// URL")
)

// Validate normalizes defaults and rejects unsafe or unusable definitions.
func (t *Task) Validate() error {
	t.Name = strings.TrimSpace(t.Name)
	if t.Name == "" {
		return errNameRequired
	}

	usesConnection := t.ConnectionID != nil && *t.ConnectionID > 0

	// With a saved connection the DSN is supplied at run time; without one it's
	// required up front. The driver is always known (set from the connection by
	// the handler, or provided inline) so operation validation can proceed.
	if !usesConnection && strings.TrimSpace(t.TargetDSN) == "" {
		return errDSNRequired
	}

	if t.TargetDriver == "" {
		t.TargetDriver = "postgres"
	}

	if t.TargetDriver != "postgres" && t.TargetDriver != "mysql" {
		return fmt.Errorf("target_driver %q must be %q or %q", t.TargetDriver, "postgres", "mysql")
	}

	if !batch.ValidTable(t.SourceTable) {
		return fmt.Errorf("source_table %q is not a valid identifier", t.SourceTable)
	}

	if !batch.ValidColumn(t.CursorColumn) {
		return fmt.Errorf("cursor_column %q is not a valid identifier", t.CursorColumn)
	}

	if t.BatchSize <= 0 {
		t.BatchSize = defaultBatchSize
	}

	if t.BatchSize > maxBatchSize {
		return errBatchSizeTooBig
	}

	if t.OperationType == "" {
		t.OperationType = OpSQL
	}

	switch t.OperationType {
	case OpSQL:
		op := strings.TrimSpace(t.OperationSQL)
		if op == "" {
			return errOperationMissing
		}

		// The operation must reference the two batch bounds. Placeholder style
		// is dialect-specific: $1/$2 on Postgres, two ? on MySQL.
		if t.TargetDriver == "mysql" {
			if strings.Count(op, "?") < 2 {
				return errOperationBoundsMySQL
			}
		} else if !strings.Contains(op, "$1") || !strings.Contains(op, "$2") {
			return errOperationBounds
		}
	case OpHTTP:
		if strings.TrimSpace(t.OperationURL) == "" {
			return errCallbackMissing
		}

		if !strings.HasPrefix(t.OperationURL, "http://") && !strings.HasPrefix(t.OperationURL, "https://") {
			return errCallbackScheme
		}
	default:
		return fmt.Errorf("operation_type %q must be %q or %q", t.OperationType, OpSQL, OpHTTP)
	}

	if t.RatePerSec < 0 {
		return errNegativeRate
	}

	return nil
}
