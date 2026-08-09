// Package apierr maps internal store/service errors to GoFr HTTP errors so the
// API returns correct status codes (404/409/400) instead of a blanket 500 that
// leaks database internals.
package apierr

import (
	"database/sql"
	"errors"
	"strings"

	gofrhttp "gofr.dev/pkg/gofr/http"

	"marathon/internal/models"
	"marathon/internal/store"
)

// Map converts err to the appropriate HTTP error. It returns err unchanged when
// no mapping applies (GoFr then treats it as 500).
func Map(err error, entity, id string) error {
	if err == nil {
		return nil
	}

	switch {
	case errors.Is(err, sql.ErrNoRows),
		errors.Is(err, store.ErrConnectionNotFound):
		return gofrhttp.ErrorEntityNotFound{Name: entity, Value: id}

	case errors.Is(err, store.ErrActiveRunExists),
		errors.Is(err, store.ErrConnectionInUse),
		isUniqueViolation(err):
		return gofrhttp.ErrorEntityAlreadyExist{}

	case errors.Is(err, models.ErrInvalidTransition):
		return gofrhttp.ErrorInvalidParam{Params: []string{err.Error()}}

	default:
		return err
	}
}

// isUniqueViolation reports whether err is a Postgres/MySQL duplicate-key
// error, matched by SQLSTATE / message shape (portable across drivers).
func isUniqueViolation(err error) bool {
	s := err.Error()
	return strings.Contains(s, "23505") || // Postgres unique_violation
		strings.Contains(s, "duplicate key value") ||
		strings.Contains(s, "Duplicate entry") // MySQL
}
