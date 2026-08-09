package migrations

import "gofr.dev/pkg/gofr/migration"

// Adds HTTP-callback operation support: tasks can post batches to the
// customer's own service instead of running SQL on the target.
func addOperationType() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				ALTER TABLE tasks
					ADD COLUMN IF NOT EXISTS operation_type TEXT NOT NULL DEFAULT 'sql',
					ADD COLUMN IF NOT EXISTS operation_url  TEXT NOT NULL DEFAULT '';
				ALTER TABLE tasks ALTER COLUMN operation_sql DROP NOT NULL`)

			return err
		},
	}
}
