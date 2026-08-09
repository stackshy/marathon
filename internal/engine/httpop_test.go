package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"marathon/internal/models"
	"marathon/internal/store"
)

// A callback service that "processes" every row it receives, but reports the
// row whose id == 777 as failed — exercising the quarantine path end to end.
func TestIntegration_HTTPCallback(t *testing.T) {
	control, target := openOrSkip(t)
	controlSchema(t, control)

	const n = 5000
	seedTarget(t, target, "items", n, "")

	var seen int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req callbackRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		var resp callbackResponse
		for _, row := range req.Rows {
			seen++
			key, _ := row["_row_key"].(string)
			id, _ := row["id"].(float64)

			res := struct {
				RowKey string `json:"row_key"`
				OK     bool   `json:"ok"`
				Error  string `json:"error"`
			}{RowKey: key, OK: true}

			if int(id) == 777 {
				res.OK = false
				res.Error = "simulated downstream rejection"
			}

			resp.Results = append(resp.Results, res)
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	task := &models.Task{
		Name: "http-callback", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000,
		OperationType: models.OpHTTP, OperationURL: srv.URL,
	}
	newTask(t, control, task)

	run, err := (store.RunStore{}).Create(context.Background(), control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	NewRunner(control, nopLogger{}, *task, run.ID).Run(context.Background())

	assertState(t, control, run.ID, models.RunSucceeded)

	if seen != n {
		t.Errorf("callback saw %d rows, want %d", seen, n)
	}

	q, err := (store.QuarantineStore{}).ListForRun(context.Background(), control, run.ID)
	if err != nil {
		t.Fatal(err)
	}

	if len(q) != 1 || q[0].RowKey != "i:777" {
		t.Fatalf("quarantine = %+v, want exactly [i:777]", q)
	}

	// rows_affected counts the successful callbacks (all but the one rejection).
	var affected int64
	control.QueryRow(`SELECT rows_affected FROM runs WHERE id=$1`, run.ID).Scan(&affected)
	if affected != n-1 {
		t.Errorf("rows_affected = %d, want %d", affected, n-1)
	}
}
