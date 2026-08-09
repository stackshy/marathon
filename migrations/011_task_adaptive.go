package migrations

import "gofr.dev/pkg/gofr/migration"

// Adds the adaptive auto-throttle opt-in: when true, the worker steers the rate
// by observed target-DB latency, using rate_per_sec as the ceiling.
func addAdaptive() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				ALTER TABLE tasks
					ADD COLUMN IF NOT EXISTS adaptive BOOLEAN NOT NULL DEFAULT false`)

			return err
		},
	}
}
