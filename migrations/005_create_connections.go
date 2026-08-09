package migrations

import "gofr.dev/pkg/gofr/migration"

// Connections (named, encrypted DSNs) land in Phase 4; MVP tasks carry their
// DSN directly. Table ships now to keep migration numbering stable.
func createConnections() migration.Migrate {
	return migration.Migrate{
		UP: func(d migration.Datasource) error {
			_, err := d.SQL.Exec(`
				CREATE TABLE IF NOT EXISTS connections (
					id            BIGSERIAL PRIMARY KEY,
					name          TEXT        NOT NULL UNIQUE,
					driver        TEXT        NOT NULL,
					encrypted_dsn TEXT        NOT NULL,
					created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
				)`)

			return err
		},
	}
}
