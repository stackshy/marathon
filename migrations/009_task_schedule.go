package migrations

import "gofr.dev/pkg/gofr/migration"

// Adds recurring-task support: a task can start a run every N seconds.
func addSchedule() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				ALTER TABLE tasks
					ADD COLUMN IF NOT EXISTS schedule_seconds INT NOT NULL DEFAULT 0`)

			return err
		},
	}
}
