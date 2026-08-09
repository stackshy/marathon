// Package stream fans out live run progress to websocket subscribers.
// In Phase 3 the in-process hub is backed by Redis pub/sub so any control-plane
// replica can serve any subscriber; the Hub API stays the same.
package stream

import (
	"sync"

	"marathon/internal/engine"
)

// Hub is an in-process publish/subscribe broker keyed by run ID.
type Hub struct {
	mu   sync.RWMutex
	subs map[int64]map[int]chan engine.Progress
	next int
}

func NewHub() *Hub {
	return &Hub{subs: make(map[int64]map[int]chan engine.Progress)}
}

// Publish delivers a progress update to every subscriber of its run.
// It never blocks: a slow subscriber drops the update rather than stalling
// the runner (the next update supersedes it anyway).
func (h *Hub) Publish(p engine.Progress) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	for _, ch := range h.subs[p.RunID] {
		select {
		case ch <- p:
		default:
		}
	}
}

// Subscribe returns a channel of updates for a run and an unsubscribe func.
func (h *Hub) Subscribe(runID int64) (<-chan engine.Progress, func()) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.subs[runID] == nil {
		h.subs[runID] = make(map[int]chan engine.Progress)
	}

	id := h.next
	h.next++

	ch := make(chan engine.Progress, 16)
	h.subs[runID][id] = ch

	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()

		if subs := h.subs[runID]; subs != nil {
			if c, ok := subs[id]; ok {
				close(c)
				delete(subs, id)
			}

			if len(subs) == 0 {
				delete(h.subs, runID)
			}
		}
	}
}
