package migrations

import "gofr.dev/pkg/gofr/migration"

func createRuns() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				CREATE TABLE IF NOT EXISTS runs (
					id             BIGSERIAL PRIMARY KEY,
					task_id        BIGINT      NOT NULL REFERENCES tasks(id),
					state          TEXT        NOT NULL,
					rows_total     BIGINT      NOT NULL DEFAULT -1,
					rows_processed BIGINT      NOT NULL DEFAULT 0,
					rows_affected  BIGINT      NOT NULL DEFAULT 0,
					last_cursor    TEXT        NOT NULL DEFAULT '',
					error          TEXT        NOT NULL DEFAULT '',
					heartbeat_at   TIMESTAMPTZ,
					started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
					finished_at    TIMESTAMPTZ,
					created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
				);
				CREATE INDEX IF NOT EXISTS runs_state_idx ON runs(state);
				CREATE INDEX IF NOT EXISTS runs_task_idx  ON runs(task_id)`)

			return err
		},
	}
}
