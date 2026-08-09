// Package migrations defines the control-store schema. The full schema ships as
// a single baseline migration; add new numbered migrations after it for future
// changes.
package migrations

import "gofr.dev/pkg/gofr/migration"

func All() map[int64]migration.Migrate {
	return map[int64]migration.Migrate{
		1: schema(),
	}
}
