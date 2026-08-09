package migrations

import "gofr.dev/pkg/gofr/migration"

func createTasks() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				CREATE TABLE IF NOT EXISTS tasks (
					id            BIGSERIAL PRIMARY KEY,
					name          TEXT        NOT NULL UNIQUE,
					target_dsn    TEXT        NOT NULL,
					source_table  TEXT        NOT NULL,
					cursor_column TEXT        NOT NULL,
					row_filter    TEXT        NOT NULL DEFAULT '',
					batch_size    INT         NOT NULL DEFAULT 1000,
					operation_sql TEXT        NOT NULL,
					rate_per_sec  INT         NOT NULL DEFAULT 0,
					created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
				)`)

			return err
		},
	}
}
