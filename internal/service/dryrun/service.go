// Package dryrun analyzes a task without persisting any change to the target
// database. It reports how many rows the operation would touch and shows a
// sample of before/after row states, computed inside a transaction that is
// always rolled back.
package dryrun

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"marathon/internal/engine"
	"marathon/internal/engine/batch"
	"marathon/internal/models"
)

const sampleSize = 20

// Report is the result of a dry run.
type Report struct {
	PlannedRows int64    `json:"planned_rows"`
	SampleCount int      `json:"sample_count"`
	Samples     []Sample `json:"samples"`
}

// Sample is one row's state before and after the operation would apply.
type Sample struct {
	RowKey string         `json:"row_key"`
	Before map[string]any `json:"before"`
	After  map[string]any `json:"after"`
}

// Analyze connects to the task's target, counts affected rows, and computes a
// small before/after diff — all rolled back so nothing is written.
func Analyze(ctx context.Context, task models.Task) (Report, error) {
	dialect := batch.DialectFor(task.TargetDriver)

	db, err := engine.OpenTarget(dialect.DriverName(), task.TargetDSN)
	if err != nil {
		return Report{}, fmt.Errorf("open target: %w", err)
	}
	defer db.Close()

	pingCtx, cancelPing := context.WithTimeout(ctx, 10*time.Second)
	err = db.PingContext(pingCtx)
	cancelPing()
	if err != nil {
		return Report{}, fmt.Errorf("connect to target: %w", err)
	}

	src := batch.Source{Table: task.SourceTable, CursorColumn: task.CursorColumn, Filter: task.RowFilter, Dialect: dialect}

	var rep Report

	// Bound the count so dry-run on a huge table can't hang the request.
	countCtx, cancelCount := context.WithTimeout(ctx, 5*time.Minute)
	err = db.QueryRowContext(countCtx, batch.CountQuery(src)).Scan(&rep.PlannedRows)
	cancelCount()
	if err != nil {
		return Report{}, fmt.Errorf("count planned rows: %w", err)
	}

	// Everything below runs in a transaction we roll back: the operation is
	// applied to the sample rows only so we can read their "after" state.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return Report{}, fmt.Errorf("begin dry-run tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // rollback is the whole point

	b, err := batch.NextBounds(ctx, tx, src, nil, sampleSize)
	if err != nil {
		return Report{}, err
	}

	if b.Count == 0 {
		return rep, nil
	}

	before, err := selectRows(ctx, tx, task, b.Keys)
	if err != nil {
		return Report{}, err
	}

	// HTTP-callback operations run in the customer's service, so a local
	// before/after diff isn't possible — report the plan and current rows only.
	if task.OperationType == models.OpHTTP {
		for _, key := range b.Keys {
			enc, _ := batch.Encode(key)
			rep.Samples = append(rep.Samples, Sample{RowKey: enc, Before: before[fmt.Sprint(key)]})
		}

		rep.SampleCount = len(rep.Samples)

		return rep, nil
	}

	if _, err := tx.ExecContext(ctx, task.OperationSQL, b.Lo, b.Hi); err != nil {
		return Report{}, fmt.Errorf("apply operation to sample: %w", err)
	}

	after, err := selectRows(ctx, tx, task, b.Keys)
	if err != nil {
		return Report{}, err
	}

	for _, key := range b.Keys {
		enc, _ := batch.Encode(key)
		rep.Samples = append(rep.Samples, Sample{
			RowKey: enc,
			Before: before[fmt.Sprint(key)],
			After:  after[fmt.Sprint(key)],
		})
	}

	rep.SampleCount = len(rep.Samples)

	return rep, nil
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// selectRows fetches full rows for the given cursor keys, keyed by cursor value.
func selectRows(ctx context.Context, q queryer, task models.Task, keys []any) (map[string]map[string]any, error) {
	if len(keys) == 0 {
		return nil, nil
	}

	dialect := batch.DialectFor(task.TargetDriver)
	col := dialect.QuoteIdent(task.CursorColumn)
	table := dialect.QuoteTable(task.SourceTable)

	placeholders := make([]byte, 0, len(keys)*4)
	args := make([]any, len(keys))

	for i := range keys {
		if i > 0 {
			placeholders = append(placeholders, ',')
		}

		if dialect == batch.MySQL {
			placeholders = append(placeholders, '?')
		} else {
			placeholders = append(placeholders, fmt.Sprintf("$%d", i+1)...)
		}

		args[i] = keys[i]
	}

	query := fmt.Sprintf("SELECT * FROM %s WHERE %s IN (%s)", table, col, placeholders)

	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select sample rows: %w", err)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	out := make(map[string]map[string]any)

	for rows.Next() {
		cells := make([]any, len(cols))
		ptrs := make([]any, len(cols))

		for i := range cells {
			ptrs[i] = &cells[i]
		}

		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("scan sample row: %w", err)
		}

		row := make(map[string]any, len(cols))

		var keyVal any

		for i, c := range cols {
			v := normalizeCell(cells[i])
			row[c] = v

			if c == task.CursorColumn {
				keyVal = batch.Normalize(cells[i])
			}
		}

		out[fmt.Sprint(keyVal)] = row
	}

	return out, rows.Err()
}

func normalizeCell(v any) any {
	if b, ok := v.([]byte); ok {
		return string(b)
	}

	return v
}
