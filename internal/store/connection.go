package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"marathon/internal/models"
	"marathon/internal/secret"
)

// ErrConnectionNotFound is returned when a connection id doesn't exist.
var ErrConnectionNotFound = errors.New("connection not found")

// ErrConnectionInUse is returned when deleting a connection that a task uses.
var ErrConnectionInUse = errors.New("connection is in use by a task")

type ConnectionStore struct{}

// Create encrypts the DSN and stores the connection, returning its metadata.
func (ConnectionStore) Create(ctx context.Context, db DB, name, driver, dsn string) (models.Connection, error) {
	enc, err := secret.Default().Encrypt(dsn)
	if err != nil {
		return models.Connection{}, fmt.Errorf("encrypt dsn: %w", err)
	}

	var c models.Connection

	err = db.QueryRowContext(ctx, `
		INSERT INTO connections (name, driver, encrypted_dsn)
		VALUES ($1, $2, $3)
		RETURNING id, name, driver, created_at`,
		name, driver, enc,
	).Scan(&c.ID, &c.Name, &c.Driver, &c.CreatedAt)
	if err != nil {
		return models.Connection{}, fmt.Errorf("create connection: %w", err)
	}

	return c, nil
}

// List returns all connections' metadata (never the DSN).
func (ConnectionStore) List(ctx context.Context, db DB) ([]models.Connection, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT id, name, driver, created_at FROM connections ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("list connections: %w", err)
	}
	defer rows.Close()

	out := []models.Connection{}

	for rows.Next() {
		var c models.Connection
		if err := rows.Scan(&c.ID, &c.Name, &c.Driver, &c.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan connection: %w", err)
		}

		out = append(out, c)
	}

	return out, rows.Err()
}

// Resolve returns a connection's driver and decrypted DSN — for internal use
// (opening the target), never exposed over the API.
func (ConnectionStore) Resolve(ctx context.Context, db DB, id int64) (driver, dsn string, err error) {
	var enc string

	err = db.QueryRowContext(ctx,
		`SELECT driver, encrypted_dsn FROM connections WHERE id = $1`, id).Scan(&driver, &enc)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", fmt.Errorf("%w: %d", ErrConnectionNotFound, id)
	}

	if err != nil {
		return "", "", fmt.Errorf("resolve connection %d: %w", id, err)
	}

	dsn, err = secret.Default().Decrypt(enc)
	if err != nil {
		return "", "", fmt.Errorf("decrypt connection %d dsn: %w", id, err)
	}

	return driver, dsn, nil
}

// Delete removes a connection, refusing if a task still references it.
func (ConnectionStore) Delete(ctx context.Context, db DB, id int64) error {
	var used int
	if err := db.QueryRowContext(ctx,
		`SELECT count(*) FROM tasks WHERE connection_id = $1`, id).Scan(&used); err != nil {
		return fmt.Errorf("check connection %d usage: %w", id, err)
	}

	if used > 0 {
		return fmt.Errorf("%w: %d task(s) reference it", ErrConnectionInUse, used)
	}

	res, err := db.ExecContext(ctx, `DELETE FROM connections WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete connection %d: %w", id, err)
	}

	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("%w: %d", ErrConnectionNotFound, id)
	}

	return nil
}

// ResolveInto fills a task's TargetDriver/TargetDSN from its saved connection,
// if it references one. No-op for tasks that carry an inline DSN.
func (s ConnectionStore) ResolveInto(ctx context.Context, db DB, task *models.Task) error {
	if task.ConnectionID == nil || *task.ConnectionID == 0 {
		return nil
	}

	driver, dsn, err := s.Resolve(ctx, db, *task.ConnectionID)
	if err != nil {
		return err
	}

	task.TargetDriver = driver
	task.TargetDSN = dsn

	return nil
}
