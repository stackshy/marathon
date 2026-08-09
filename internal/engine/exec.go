package engine

import (
	"context"
	"database/sql"
	"fmt"

	"marathon/internal/engine/batch"
	"marathon/internal/models"
	"marathon/internal/store"
)

// applyBatch runs the task operation over a whole batch. If the batch fails, it
// retries each row individually: genuinely-bad rows are quarantined and the run
// continues, but if EVERY row fails the error is systemic (bad SQL, dead
// target) and is returned so the caller can fail the run.
//
// Shared by the sequential Runner and the lease-based worker so both get
// identical quarantine semantics.
func applyBatch(
	ctx context.Context,
	target *sql.DB,
	task models.Task,
	b batch.Bounds,
	quarantine store.QuarantineStore,
	control store.DB,
	runID int64,
	log store.Logger,
) (affected int64, err error) {
	if task.OperationType == models.OpHTTP {
		return applyHTTPBatch(ctx, target, task, b, quarantine, control, runID, log)
	}

	res, execErr := target.ExecContext(ctx, task.OperationSQL, b.Lo, b.Hi)
	if execErr == nil {
		n, _ := res.RowsAffected()
		return n, nil
	}

	batchErr := execErr

	var failed int64

	for _, key := range b.Keys {
		res, rowErr := target.ExecContext(ctx, task.OperationSQL, key, key)
		if rowErr != nil {
			failed++

			enc, _ := batch.Encode(key)
			if qErr := quarantine.Add(ctx, control, runID, enc, rowErr.Error()); qErr != nil {
				log.Errorf("run %d: quarantine write failed: %v", runID, qErr)
			}

			continue
		}

		n, _ := res.RowsAffected()
		affected += n
	}

	if failed == int64(len(b.Keys)) {
		return 0, fmt.Errorf("operation on batch [%v, %v] failed for every row: %w", b.Lo, b.Hi, batchErr)
	}

	if failed > 0 {
		log.Infof("run %d: batch [%v, %v] quarantined %d/%d rows", runID, b.Lo, b.Hi, failed, len(b.Keys))
	}

	return affected, nil
}
