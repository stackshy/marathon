package engine

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"marathon/internal/models"
	"marathon/internal/store"
)

func mysqlDSN() string {
	if v := os.Getenv("MARATHON_TEST_MYSQL_DSN"); v != "" {
		return v
	}

	return "demo:demo@tcp(localhost:3307)/demo"
}

func openMySQLOrSkip(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("mysql", mysqlDSN())
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if db.PingContext(ctx) != nil {
		t.Skip("MySQL target not reachable; run `make up`")
	}

	return db
}

func seedMySQL(t *testing.T, db *sql.DB, n int) {
	t.Helper()

	if _, err := db.Exec(`DROP TABLE IF EXISTS items`); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Exec(`CREATE TABLE items (id BIGINT PRIMARY KEY, applied INT NOT NULL DEFAULT 0)`); err != nil {
		t.Fatal(err)
	}

	// Recursive CTE to generate rows; raise the default recursion cap.
	if _, err := db.Exec(`SET SESSION cte_max_recursion_depth = 1000000`); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Exec(`INSERT INTO items (id)
		WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < ?)
		SELECT n FROM seq`, n); err != nil {
		t.Fatal(err)
	}
}

// Proves the MySQL dialect end to end: the control store stays Postgres, the
// target is MySQL, the operation uses ? placeholders, and every row is applied
// exactly once.
func TestIntegration_MySQLTarget(t *testing.T) {
	control, _ := openOrSkip(t)
	controlSchema(t, control)

	my := openMySQLOrSkip(t)
	defer my.Close()

	const n = 5000
	seedMySQL(t, my, n)

	task := &models.Task{
		Name: "mysql-backfill", TargetDriver: "mysql", TargetDSN: mysqlDSN(),
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= ? AND id <= ?",
	}
	newTask(t, control, task)

	run, err := (store.RunStore{}).Create(context.Background(), control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	NewRunner(control, nopLogger{}, *task, run.ID).Run(context.Background())

	assertState(t, control, run.ID, models.RunSucceeded)

	var notOnce, total int64
	my.QueryRow(`SELECT count(*) FROM items WHERE applied <> 1`).Scan(&notOnce)
	my.QueryRow(`SELECT count(*) FROM items`).Scan(&total)

	if notOnce != 0 {
		t.Errorf("%d MySQL rows not applied exactly once", notOnce)
	}

	if total != n {
		t.Errorf("MySQL row count = %d, want %d", total, n)
	}
}
