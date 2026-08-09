package migrations

import "gofr.dev/pkg/gofr/migration"

// Lets a task reference a saved connection instead of carrying an inline DSN.
func addTaskConnection() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				ALTER TABLE tasks
					ADD COLUMN IF NOT EXISTS connection_id BIGINT REFERENCES connections(id)`)

			return err
		},
	}
}
