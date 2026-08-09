package migrations

import "gofr.dev/pkg/gofr/migration"

// Enforces at most one active (queued/running/paused) run per task at the DB
// level. This closes the check-then-insert race in StartRun: two concurrent
// starts (manual + scheduler, or double-click) can no longer both create a run.
func oneActiveRunPerTask() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			// Defensive: collapse any pre-existing duplicates before adding the
			// unique index, keeping only the newest active run per task.
			if _, err := d.SQL.Exec(`
				UPDATE runs SET state = 'killed', finished_at = now()
				WHERE state IN ('queued','running','paused')
				  AND id NOT IN (
				        SELECT max(id) FROM runs
				        WHERE state IN ('queued','running','paused')
				        GROUP BY task_id)`); err != nil {
				return err
			}

			_, err := d.SQL.Exec(`
				CREATE UNIQUE INDEX IF NOT EXISTS runs_one_active_per_task
				ON runs (task_id)
				WHERE state IN ('queued','running','paused')`)

			return err
		},
	}
}
