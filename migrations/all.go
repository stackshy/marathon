// Package migrations defines the control-store schema. Each migration is
// numbered and immutable once shipped.
package migrations

import "gofr.dev/pkg/gofr/migration"

func All() map[int64]migration.Migrate {
	return map[int64]migration.Migrate{
		1: createTasks(),
		2: createRuns(),
		3: createCheckpoints(),
		4: createQuarantine(),
		5: createConnections(),
		6: createRunEvents(),
		7: addOperationType(),
		8: addTargetDriver(),
		9: addSchedule(),
		10: addTaskConnection(),
		11: addAdaptive(),
		12: oneActiveRunPerTask(),
	}
}
