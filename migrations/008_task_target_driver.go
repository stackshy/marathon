package migrations

import "gofr.dev/pkg/gofr/migration"

// Adds MySQL target support: tasks record which driver/dialect their target
// database uses.
func addTargetDriver() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				ALTER TABLE tasks
					ADD COLUMN IF NOT EXISTS target_driver TEXT NOT NULL DEFAULT 'postgres'`)

			return err
		},
	}
}
