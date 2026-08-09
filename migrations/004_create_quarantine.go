package migrations

import "gofr.dev/pkg/gofr/migration"

// Quarantine lands in Phase 2; the table ships now so early runs already
// have somewhere to record row-level failures once the executor emits them.
func createQuarantine() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				CREATE TABLE IF NOT EXISTS quarantined_rows (
					id          BIGSERIAL PRIMARY KEY,
					run_id      BIGINT      NOT NULL REFERENCES runs(id),
					row_key     TEXT        NOT NULL,
					payload     JSONB,
					error       TEXT        NOT NULL,
					retry_state TEXT        NOT NULL DEFAULT 'pending',
					created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
				);
				CREATE INDEX IF NOT EXISTS quarantine_run_idx ON quarantined_rows(run_id)`)

			return err
		},
	}
}
