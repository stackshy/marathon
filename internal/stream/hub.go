// Package stream fans out live run progress to websocket subscribers.
// In Phase 3 the in-process hub is backed by Redis pub/sub so any control-plane
// replica can serve any subscriber; the Hub API stays the same.
package stream

import (
	"sync"

	"marathon/internal/engine"
)

// deadSubscriberMisses is how many consecutive full-buffer publishes mark a
// subscriber as dead. GoFr never tells us when a browser tab closes, so a
// subscriber whose buffer stays full (nobody draining) is our signal that the
// client is gone; we then drop it to prevent an unbounded subscription leak.
// A live client drains within milliseconds, resetting its miss counter.
const deadSubscriberMisses = 64

type subscriber struct {
	ch     chan engine.Progress
	misses int
}

// Hub is an in-process publish/subscribe broker keyed by run ID.
type Hub struct {
	mu   sync.Mutex
	subs map[int64]map[int]*subscriber
	next int
}

func NewHub() *Hub {
	return &Hub{subs: make(map[int64]map[int]*subscriber)}
}

// Publish delivers a progress update to every subscriber of its run. It never
// blocks: a slow subscriber drops the update (the next one supersedes it). A
// subscriber that keeps missing is assumed disconnected and is reaped.
func (h *Hub) Publish(p engine.Progress) {
	h.mu.Lock()
	defer h.mu.Unlock()

	subs := h.subs[p.RunID]
	for id, s := range subs {
		select {
		case s.ch <- p:
			s.misses = 0
		default:
			s.misses++
			if s.misses >= deadSubscriberMisses {
				close(s.ch)
				delete(subs, id)
			}
		}
	}

	if len(subs) == 0 {
		delete(h.subs, p.RunID)
	}
}

// Subscribe returns a channel of updates for a run and an unsubscribe func.
// The unsubscribe func is idempotent and safe to call after the hub has already
// reaped a dead subscriber.
func (h *Hub) Subscribe(runID int64) (<-chan engine.Progress, func()) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.subs[runID] == nil {
		h.subs[runID] = make(map[int]*subscriber)
	}

	id := h.next
	h.next++

	ch := make(chan engine.Progress, 16)
	h.subs[runID][id] = &subscriber{ch: ch}

	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()

		if subs := h.subs[runID]; subs != nil {
			if s, ok := subs[id]; ok {
				close(s.ch)
				delete(subs, id)
			}

			if len(subs) == 0 {
				delete(h.subs, runID)
			}
		}
	}
}
