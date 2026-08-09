package migrations

import "gofr.dev/pkg/gofr/migration"

func createRunEvents() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				CREATE TABLE IF NOT EXISTS run_events (
					id         BIGSERIAL PRIMARY KEY,
					run_id     BIGINT      NOT NULL REFERENCES runs(id),
					actor      TEXT        NOT NULL DEFAULT 'system',
					event      TEXT        NOT NULL,
					detail     TEXT        NOT NULL DEFAULT '',
					created_at TIMESTAMPTZ NOT NULL DEFAULT now()
				);
				CREATE INDEX IF NOT EXISTS run_events_run_idx ON run_events(run_id)`)

			return err
		},
	}
}
