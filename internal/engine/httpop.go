package engine

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"marathon/internal/engine/batch"
	"marathon/internal/models"
	"marathon/internal/store"
)

// httpClient is shared; per-batch timeouts come from the request context.
var httpClient = &http.Client{Timeout: 30 * time.Second}

// placeholder returns the nth bound-parameter token for the dialect.
func placeholder(d batch.Dialect, n int) string {
	if d == batch.MySQL {
		return "?"
	}

	return fmt.Sprintf("$%d", n)
}

// callbackRequest is the JSON body posted to the customer's service per batch.
type callbackRequest struct {
	RunID int64            `json:"run_id"`
	Rows  []map[string]any `json:"rows"`
}

// callbackResponse is the expected reply: a per-row result. A row is applied
// unless it is explicitly reported failed.
type callbackResponse struct {
	Results []struct {
		RowKey string `json:"row_key"`
		OK     bool   `json:"ok"`
		Error  string `json:"error"`
	} `json:"results"`
}

// applyHTTPBatch posts a batch of full rows to the task's callback URL and
// quarantines any rows the service reports as failed. A transport error or a
// non-2xx response is treated as a systemic batch failure.
func applyHTTPBatch(
	ctx context.Context,
	target *sql.DB,
	task models.Task,
	b batch.Bounds,
	quarantine store.QuarantineStore,
	control store.DB,
	runID int64,
	log store.Logger,
) (int64, error) {
	rows, err := fetchRows(ctx, target, task, b.Keys)
	if err != nil {
		return 0, err
	}

	body, err := json.Marshal(callbackRequest{RunID: runID, Rows: rows})
	if err != nil {
		return 0, fmt.Errorf("marshal callback body: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, task.OperationURL, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("callback to %s: %w", task.OperationURL, err)
	}
	defer resp.Body.Close()

	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("callback returned %d: %s", resp.StatusCode, string(payload))
	}

	var cr callbackResponse
	if err := json.Unmarshal(payload, &cr); err != nil {
		return 0, fmt.Errorf("decode callback response: %w", err)
	}

	var affected, failed int64

	for _, r := range cr.Results {
		if r.OK {
			affected++
			continue
		}

		failed++
		if qErr := quarantine.Add(ctx, control, runID, r.RowKey, r.Error); qErr != nil {
			log.Errorf("run %d: quarantine write failed: %v", runID, qErr)
		}
	}

	// Rows the service never mentioned count as applied (fire-and-forget rows).
	if len(cr.Results) == 0 {
		affected = int64(len(rows))
	}

	if failed > 0 {
		log.Infof("run %d: batch [%v, %v] callback quarantined %d/%d rows", runID, b.Lo, b.Hi, failed, len(rows))
	}

	return affected, nil
}

// fetchRows loads full rows for the given cursor keys as JSON-ready maps. Each
// row carries a "_row_key" (the encoded cursor value) so the callback service
// can report per-row success/failure back to us.
func fetchRows(ctx context.Context, db *sql.DB, task models.Task, keys []any) ([]map[string]any, error) {
	if len(keys) == 0 {
		return nil, nil
	}

	dialect := batch.DialectFor(task.TargetDriver)
	col := dialect.QuoteIdent(task.CursorColumn)
	table := dialect.QuoteTable(task.SourceTable)

	ph := make([]byte, 0, len(keys)*4)
	args := make([]any, len(keys))

	for i := range keys {
		if i > 0 {
			ph = append(ph, ',')
		}

		ph = append(ph, placeholder(dialect, i+1)...)
		args[i] = keys[i]
	}

	query := fmt.Sprintf("SELECT * FROM %s WHERE %s IN (%s) ORDER BY %s", table, col, ph, col)

	rs, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("fetch batch rows: %w", err)
	}
	defer rs.Close()

	cols, err := rs.Columns()
	if err != nil {
		return nil, err
	}

	var out []map[string]any

	for rs.Next() {
		cells := make([]any, len(cols))
		ptrs := make([]any, len(cols))

		for i := range cells {
			ptrs[i] = &cells[i]
		}

		if err := rs.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("scan batch row: %w", err)
		}

		row := make(map[string]any, len(cols)+1)

		for i, c := range cols {
			v := cells[i]
			if bs, ok := v.([]byte); ok {
				v = string(bs)
			}

			row[c] = v

			if c == task.CursorColumn {
				if enc, err := batch.Encode(batch.Normalize(cells[i])); err == nil {
					row["_row_key"] = enc
				}
			}
		}

		out = append(out, row)
	}

	return out, rs.Err()
}
