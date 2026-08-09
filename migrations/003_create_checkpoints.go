package migrations

import "gofr.dev/pkg/gofr/migration"

func createCheckpoints() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				CREATE TABLE IF NOT EXISTS checkpoints (
					id         BIGSERIAL PRIMARY KEY,
					run_id     BIGINT      NOT NULL REFERENCES runs(id),
					cursor     TEXT        NOT NULL,
					batch_rows INT         NOT NULL,
					created_at TIMESTAMPTZ NOT NULL DEFAULT now()
				);
				CREATE INDEX IF NOT EXISTS checkpoints_run_idx ON checkpoints(run_id, id DESC)`)

			return err
		},
	}
}
