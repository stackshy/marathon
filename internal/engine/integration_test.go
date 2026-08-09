package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"marathon/internal/models"
	"marathon/internal/store"
)

// These tests need real Postgres. `make itest` starts the compose DBs and sets
// the DSNs; without them the tests skip so `go test ./...` stays hermetic.
//
//	control store → MARATHON_TEST_CONTROL_DSN (default localhost:5433)
//	target DB     → MARATHON_TEST_TARGET_DSN  (default localhost:5434)

func dsn(env, def string) string {
	if v := os.Getenv(env); v != "" {
		return v
	}

	return def
}

type nopLogger struct{}

func (nopLogger) Errorf(string, ...any) {}
func (nopLogger) Infof(string, ...any)  {}

func openOrSkip(t *testing.T) (control, target *sql.DB) {
	t.Helper()

	c, err := sql.Open("pgx", dsn("MARATHON_TEST_CONTROL_DSN", "postgres://marathon:marathon@localhost:5433/marathon?sslmode=disable"))
	if err != nil {
		t.Fatal(err)
	}

	tg, err := sql.Open("pgx", dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if c.PingContext(ctx) != nil || tg.PingContext(ctx) != nil {
		t.Skip("integration DBs not reachable; run `make itest`")
	}

	return c, tg
}

// controlSchema creates the control tables and wipes them for a clean test.
func controlSchema(t *testing.T, db *sql.DB) {
	t.Helper()

	ddl := []string{
		`CREATE TABLE IF NOT EXISTS tasks (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE,
			target_dsn TEXT NOT NULL, source_table TEXT NOT NULL, cursor_column TEXT NOT NULL,
			row_filter TEXT NOT NULL DEFAULT '', batch_size INT NOT NULL DEFAULT 1000,
			operation_type TEXT NOT NULL DEFAULT 'sql', operation_sql TEXT NOT NULL DEFAULT '',
			operation_url TEXT NOT NULL DEFAULT '', rate_per_sec INT NOT NULL DEFAULT 0,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now())`,
		`CREATE TABLE IF NOT EXISTS runs (id BIGSERIAL PRIMARY KEY, task_id BIGINT NOT NULL REFERENCES tasks(id),
			state TEXT NOT NULL, rows_total BIGINT NOT NULL DEFAULT -1, rows_processed BIGINT NOT NULL DEFAULT 0,
			rows_affected BIGINT NOT NULL DEFAULT 0, last_cursor TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '',
			heartbeat_at TIMESTAMPTZ, started_at TIMESTAMPTZ NOT NULL DEFAULT now(), finished_at TIMESTAMPTZ,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now())`,
		`CREATE TABLE IF NOT EXISTS checkpoints (id BIGSERIAL PRIMARY KEY, run_id BIGINT NOT NULL REFERENCES runs(id),
			cursor TEXT NOT NULL, batch_rows INT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now())`,
		`CREATE TABLE IF NOT EXISTS quarantined_rows (id BIGSERIAL PRIMARY KEY, run_id BIGINT NOT NULL REFERENCES runs(id),
			row_key TEXT NOT NULL, payload JSONB, error TEXT NOT NULL, retry_state TEXT NOT NULL DEFAULT 'pending',
			created_at TIMESTAMPTZ NOT NULL DEFAULT now())`,
		`CREATE TABLE IF NOT EXISTS run_events (id BIGSERIAL PRIMARY KEY, run_id BIGINT NOT NULL REFERENCES runs(id),
			actor TEXT NOT NULL DEFAULT 'system', event TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT now())`,
	}
	for _, q := range ddl {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("control ddl: %v", err)
		}
	}

	// Idempotently reconcile columns added by later migrations, so the test is
	// robust whether the control DB is fresh or predates them.
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS connections (
		id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE, driver TEXT NOT NULL,
		encrypted_dsn TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		t.Fatalf("control connections ddl: %v", err)
	}

	if _, err := db.Exec(`ALTER TABLE tasks
		ADD COLUMN IF NOT EXISTS operation_type   TEXT NOT NULL DEFAULT 'sql',
		ADD COLUMN IF NOT EXISTS operation_url    TEXT NOT NULL DEFAULT '',
		ADD COLUMN IF NOT EXISTS target_driver    TEXT NOT NULL DEFAULT 'postgres',
		ADD COLUMN IF NOT EXISTS schedule_seconds INT  NOT NULL DEFAULT 0,
		ADD COLUMN IF NOT EXISTS connection_id    BIGINT REFERENCES connections(id),
		ADD COLUMN IF NOT EXISTS adaptive         BOOLEAN NOT NULL DEFAULT false`); err != nil {
		t.Fatalf("control alter: %v", err)
	}

	// Partial unique index: at most one active run per task (matches migration 012).
	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS runs_one_active_per_task
		ON runs (task_id) WHERE state IN ('queued','running','paused')`); err != nil {
		t.Fatalf("control unique index: %v", err)
	}

	// Clean slate. TRUNCATE ... CASCADE resets identities too.
	if _, err := db.Exec(`TRUNCATE run_events, quarantined_rows, checkpoints, runs, tasks, connections RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("truncate control: %v", err)
	}
}

// seedTarget creates a fresh N-row table with an `applied` counter column.
// applied==1 means the operation ran exactly once for that row.
func seedTarget(t *testing.T, db *sql.DB, table string, n int, extraCols string) {
	t.Helper()

	if _, err := db.Exec(`DROP TABLE IF EXISTS ` + table); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Exec(fmt.Sprintf(
		`CREATE TABLE %s (id BIGSERIAL PRIMARY KEY, applied INT NOT NULL DEFAULT 0 %s)`, table, extraCols)); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Exec(fmt.Sprintf(`INSERT INTO %s (id) SELECT generate_series(1, %d)`, table, n)); err != nil {
		t.Fatal(err)
	}
}

func newTask(t *testing.T, db *sql.DB, task *models.Task) {
	t.Helper()

	if err := task.Validate(); err != nil {
		t.Fatalf("task invalid: %v", err)
	}

	if err := (store.TaskStore{}).Create(context.Background(), db, task); err != nil {
		t.Fatalf("create task: %v", err)
	}
}

func TestIntegration_FullRun(t *testing.T) {
	control, target := openOrSkip(t)
	controlSchema(t, control)

	const n = 20000
	seedTarget(t, target, "items", n, "")

	task := &models.Task{
		Name: "full-run", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	run, err := (store.RunStore{}).Create(context.Background(), control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	NewRunner(control, nopLogger{}, *task, run.ID).Run(context.Background())

	assertState(t, control, run.ID, models.RunSucceeded)

	// Oracle: every row applied exactly once.
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied <> 1", 0, "rows not applied exactly once")
	assertCount(t, target, "SELECT count(*) FROM items", n, "row count")

	// Checkpoints are monotonic and cover the whole table.
	cps, _ := (store.CheckpointStore{}).CountForRun(context.Background(), control, run.ID)
	if cps != n/1000 {
		t.Errorf("checkpoints = %d, want %d", cps, n/1000)
	}
}

func TestIntegration_CrashResume(t *testing.T) {
	control, target := openOrSkip(t)
	controlSchema(t, control)

	const (
		n         = 20000
		batchSize = 1000
		crashAt   = 5 // crash right after the 5th batch commits, before its checkpoint
	)
	seedTarget(t, target, "items", n, "")

	task := &models.Task{
		Name: "crash-resume", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: batchSize,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	run, err := (store.RunStore{}).Create(context.Background(), control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	// First "process": crash in the danger window after batch 5.
	errCrash := errors.New("simulated crash")
	r1 := NewRunner(control, nopLogger{}, *task, run.ID)
	r1.crashHook = func(idx int) error {
		if idx == crashAt {
			return errCrash
		}

		return nil
	}
	r1.Run(context.Background())

	// Crash surfaced as a failure; cursor sits at batch 4 (batch 5's checkpoint
	// never landed) so batch 5 will be re-applied on resume.
	assertState(t, control, run.ID, models.RunFailed)
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied = 1", crashAt*batchSize, "rows applied before resume")

	// Second "process": resume. Mimics the API/sweeper marking failed→running.
	if err := (store.RunStore{}).SetState(context.Background(), control, run.ID, models.RunRunning, ""); err != nil {
		t.Fatal(err)
	}

	NewRunner(control, nopLogger{}, *task, run.ID).Run(context.Background())
	assertState(t, control, run.ID, models.RunSucceeded)

	// Oracle for at-least-once-bounded-to-one-batch:
	//   * no row missed        → applied >= 1 everywhere
	//   * no widespread dup     → applied <= 2 everywhere
	//   * exactly one batch re-applied → applied==2 for precisely batch 5's ids
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied < 1", 0, "rows missed")
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied > 2", 0, "rows applied too many times")
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied = 2", batchSize, "re-applied rows count")
	assertCount(t, target, fmt.Sprintf(
		"SELECT count(*) FROM items WHERE applied = 2 AND id > %d AND id <= %d", (crashAt-1)*batchSize, crashAt*batchSize),
		batchSize, "re-applied rows are exactly batch 5")
}

func TestIntegration_Quarantine(t *testing.T) {
	control, target := openOrSkip(t)
	controlSchema(t, control)

	const n = 5000
	// A CHECK constraint makes row id=1313 fail the operation.
	seedTarget(t, target, "items", n, ", val INT")
	if _, err := target.Exec(`ALTER TABLE items ADD CONSTRAINT no_1313 CHECK (val IS NULL OR val <> 1313)`); err != nil {
		t.Fatal(err)
	}

	task := &models.Task{
		Name: "quarantine", TargetDSN: dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable"),
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000,
		OperationSQL: "UPDATE items SET val = id, applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	run, err := (store.RunStore{}).Create(context.Background(), control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	NewRunner(control, nopLogger{}, *task, run.ID).Run(context.Background())

	// One poisoned row must not kill the run.
	assertState(t, control, run.ID, models.RunSucceeded)

	q, err := (store.QuarantineStore{}).ListForRun(context.Background(), control, run.ID)
	if err != nil {
		t.Fatal(err)
	}

	if len(q) != 1 || q[0].RowKey != "i:1313" {
		t.Fatalf("quarantine = %+v, want exactly [i:1313]", q)
	}

	// Every other row applied fine.
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied = 1", n-1, "non-poisoned rows applied")
	assertCount(t, target, "SELECT count(*) FROM items WHERE id = 1313 AND applied = 0", 1, "poisoned row untouched")
}

func assertState(t *testing.T, db *sql.DB, runID int64, want models.RunState) {
	t.Helper()

	got, err := (store.RunStore{}).GetState(context.Background(), db, runID)
	if err != nil {
		t.Fatal(err)
	}

	if got != want {
		var msg string
		db.QueryRow(`SELECT error FROM runs WHERE id=$1`, runID).Scan(&msg)
		t.Fatalf("run %d state = %s, want %s (error: %q)", runID, got, want, msg)
	}
}

func assertCount(t *testing.T, db *sql.DB, query string, want int64, label string) {
	t.Helper()

	var got int64
	if err := db.QueryRow(query).Scan(&got); err != nil {
		t.Fatalf("%s: query failed: %v", label, err)
	}

	if got != want {
		t.Errorf("%s = %d, want %d", label, got, want)
	}
}
