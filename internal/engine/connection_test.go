package engine

import (
	"context"
	"testing"

	"marathon/internal/models"
	"marathon/internal/store"
)

// Proves the saved-connection path: a task carries no DSN, only a connection_id;
// the DSN is stored encrypted, resolved at run time, and the backfill runs.
func TestIntegration_SavedConnection(t *testing.T) {
	control, target := openOrSkip(t)
	controlSchema(t, control)

	const n = 5000
	seedTarget(t, target, "items", n, "")

	targetDSN := dsn("MARATHON_TEST_TARGET_DSN", "postgres://demo:demo@localhost:5434/demo?sslmode=disable")

	conns := store.ConnectionStore{}
	conn, err := conns.Create(context.Background(), control, "conn-test", "postgres", targetDSN)
	if err != nil {
		t.Fatal(err)
	}

	// The task references the connection and carries no DSN of its own.
	task := &models.Task{
		Name: "via-connection", ConnectionID: &conn.ID,
		SourceTable: "items", CursorColumn: "id", BatchSize: 1000,
		OperationSQL: "UPDATE items SET applied = applied + 1 WHERE id >= $1 AND id <= $2",
	}
	newTask(t, control, task)

	if task.TargetDSN != "" {
		t.Fatalf("task should not store a DSN when using a connection, got %q", task.TargetDSN)
	}

	// Resolve fills the DSN/driver from the (decrypted) connection.
	if err := conns.ResolveInto(context.Background(), control, task); err != nil {
		t.Fatal(err)
	}

	if task.TargetDSN != targetDSN || task.TargetDriver != "postgres" {
		t.Fatalf("resolve produced dsn=%q driver=%q", task.TargetDSN, task.TargetDriver)
	}

	run, err := (store.RunStore{}).Create(context.Background(), control, task.ID)
	if err != nil {
		t.Fatal(err)
	}

	NewRunner(control, nopLogger{}, *task, run.ID).Run(context.Background())

	assertState(t, control, run.ID, models.RunSucceeded)
	assertCount(t, target, "SELECT count(*) FROM items WHERE applied <> 1", 0, "rows not applied exactly once")

	// A connection in use by a task can't be deleted.
	if err := conns.Delete(context.Background(), control, conn.ID); err == nil {
		t.Error("deleting an in-use connection should be refused")
	}

	// An unused connection deletes fine.
	spare, err := conns.Create(context.Background(), control, "spare", "postgres", targetDSN)
	if err != nil {
		t.Fatal(err)
	}

	if err := conns.Delete(context.Background(), control, spare.ID); err != nil {
		t.Fatalf("deleting an unused connection should work: %v", err)
	}

	// Resolving a non-existent connection errors.
	missing := int64(999999)
	if err := conns.ResolveInto(context.Background(), control, &models.Task{ConnectionID: &missing}); err == nil {
		t.Error("resolving a missing connection should error")
	}
}
