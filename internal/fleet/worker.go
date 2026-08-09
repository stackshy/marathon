// Package fleet runs the data-plane worker side of fleet mode: it discovers
// running lease-based runs and processes their queues with LeaseWorkers, one
// per run per process. Scale out by launching more worker processes.
package fleet

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"marathon/internal/coord"
	"marathon/internal/engine"
	"marathon/internal/models"
	"marathon/internal/store"
)

const pollInterval = 2 * time.Second

// Manager polls the control store for running runs and keeps a LeaseWorker
// busy on each. When a run's worker returns (queue drained or run no longer
// running), the manager frees the slot so the run can be picked up again if it
// resumes.
type Manager struct {
	id  string
	db  store.DB
	rdb *redis.Client
	log store.Logger

	mu     sync.Mutex
	active map[int64]bool

	tasks store.TaskStore
	runs  store.RunStore
}

func NewManager(id string, db store.DB, rdb *redis.Client, log store.Logger) *Manager {
	return &Manager{
		id:     id,
		db:     db,
		rdb:    rdb,
		log:    log,
		active: make(map[int64]bool),
	}
}

// Run polls until ctx is canceled, launching workers for new running runs.
func (m *Manager) Run(ctx context.Context) error {
	m.log.Infof("fleet worker %s started", m.id)

	for {
		if err := m.tick(ctx); err != nil && ctx.Err() == nil {
			m.log.Errorf("fleet worker %s: %v", m.id, err)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

func (m *Manager) tick(ctx context.Context) error {
	runs, err := m.runs.ListByState(ctx, m.db, models.RunRunning)
	if err != nil {
		return err
	}

	for _, run := range runs {
		if m.claim(run.ID) {
			go m.work(ctx, run)
		}
	}

	return nil
}

func (m *Manager) work(ctx context.Context, run models.Run) {
	defer m.release(run.ID)

	// A panic in one lease must not crash the worker process (and abandon every
	// other run this process is serving). Recover and record the error.
	defer func() {
		if p := recover(); p != nil {
			m.log.Errorf("fleet worker %s: run %d panic recovered: %v", m.id, run.ID, p)
			_ = m.runs.SetError(ctx, m.db, run.ID, fmt.Sprintf("worker panic: %v", p))
		}
	}()

	task, err := m.tasks.Get(ctx, m.db, run.TaskID)
	if err != nil {
		m.log.Errorf("fleet worker %s: load task for run %d: %v", m.id, run.ID, err)
		return
	}

	if err := (store.ConnectionStore{}).ResolveInto(ctx, m.db, &task); err != nil {
		m.log.Errorf("fleet worker %s: resolve connection for run %d: %v", m.id, run.ID, err)
		return
	}

	queue := coord.NewQueue(m.rdb, run.ID)

	w := engine.NewLeaseWorker(m.id, m.db, m.log, queue, task, run.ID)
	if err := w.Run(ctx); err != nil && ctx.Err() == nil {
		m.log.Errorf("fleet worker %s: run %d: %v", m.id, run.ID, err)
	}
}

func (m *Manager) claim(runID int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.active[runID] {
		return false
	}

	m.active[runID] = true

	return true
}

func (m *Manager) release(runID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.active, runID)
}

// OpenControl opens a control-store connection for a worker process.
func OpenControl(dsn string) (*sql.DB, error) {
	return sql.Open("pgx", dsn)
}
