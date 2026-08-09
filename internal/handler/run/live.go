package run

import (
	"context"
	"sync"
	"time"

	"gofr.dev/pkg/gofr"
	"gofr.dev/pkg/gofr/websocket"

	"marathon/internal/engine"
	"marathon/internal/models"
	"marathon/internal/stream"
)

// wsDBContext returns a context safe for DB calls inside a websocket handler.
// GoFr's websocket wrapper reparents ctx.Context to itself, so passing the
// request context to database/sql triggers infinite ctx.Done() recursion.
func wsDBContext() context.Context { return context.Background() }

// heartbeat forces a periodic write so a disconnected client is detected (the
// failing write breaks GoFr's message loop). GoFr websocket handlers can't see
// path params or a cancelable context, so the client identifies its run with a
// one-line handshake message ({"run_id": N}) and we detect disconnects via the
// heartbeat write rather than context cancellation.
const heartbeat = 10 * time.Second

// LiveHandler streams run progress over a websocket. GoFr invokes the handler
// in a loop and writes whatever it returns, so each call blocks until the next
// progress update (or a heartbeat) is ready.
type LiveHandler struct {
	hub   *stream.Hub
	runs  *Handler
	conns sync.Map // connection key → *liveConn
}

type liveConn struct {
	runID    int64
	ch       <-chan engine.Progress
	unsub    func()
	terminal bool
}

func NewLive(hub *stream.Hub, runs *Handler) *LiveHandler {
	return &LiveHandler{hub: hub, runs: runs}
}

// Stream is the websocket handler registered at GET /runs/{id}/live.
func (l *LiveHandler) Stream(ctx *gofr.Context) (any, error) {
	connKey := ctx.Value(websocket.WSConnectionKey)

	existing, ok := l.conns.Load(connKey)
	if !ok {
		return l.handshake(ctx, connKey)
	}

	state := existing.(*liveConn)

	if state.terminal {
		l.drop(connKey)
		return nil, websocket.ErrorConnection // closes the socket cleanly
	}

	select {
	case p, ok := <-state.ch:
		if !ok {
			l.drop(connKey)
			return nil, websocket.ErrorConnection
		}

		if terminalState(p.State) {
			state.terminal = true
		}

		return p, nil

	case <-time.After(heartbeat):
		run, err := l.runs.runs.Get(wsDBContext(), ctx.SQL, state.runID)
		if err != nil {
			l.drop(connKey)
			return nil, err
		}

		return snapshot(run), nil
	}
}

// handshake reads the client's first message ({"run_id": N}), subscribes, and
// returns the current status so the UI paints immediately.
func (l *LiveHandler) handshake(ctx *gofr.Context, connKey any) (any, error) {
	var sub struct {
		RunID int64 `json:"run_id"`
	}

	if err := ctx.Bind(&sub); err != nil {
		return nil, err
	}

	run, err := l.runs.runs.Get(wsDBContext(), ctx.SQL, sub.RunID)
	if err != nil {
		return nil, err
	}

	ch, unsub := l.hub.Subscribe(sub.RunID)
	l.conns.Store(connKey, &liveConn{runID: sub.RunID, ch: ch, unsub: unsub})

	return snapshot(run), nil
}

func (l *LiveHandler) drop(key any) {
	if v, ok := l.conns.LoadAndDelete(key); ok {
		v.(*liveConn).unsub()
	}
}

func terminalState(s string) bool {
	return s == string(models.RunSucceeded) || s == string(models.RunFailed) || s == string(models.RunKilled)
}

func snapshot(r models.Run) engine.Progress {
	return engine.Progress{
		RunID:     r.ID,
		State:     string(r.State),
		Processed: r.RowsProcessed,
		Affected:  r.RowsAffected,
		Total:     r.RowsTotal,
		Percent:   pct(r.RowsProcessed, r.RowsTotal),
		Cursor:    r.LastCursor,
	}
}

func pct(done, total int64) float64 {
	if total <= 0 {
		return 0
	}

	p := float64(done) / float64(total) * 100
	if p > 100 {
		return 100
	}

	return p
}
