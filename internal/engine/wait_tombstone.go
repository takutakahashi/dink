package engine

import "time"

const (
	// exitRetentionLimit bounds the number of retained exit statuses kept in
	// memory. A busy daemon creating many short-lived --rm containers cannot
	// grow this store without bound.
	exitRetentionLimit = 1024
	// exitRetentionTTL keeps an exit status addressable for a short window
	// after the container record is removed. Docker keeps the status of a
	// container that is being auto-removed until outstanding waiters observe
	// it; the window is a bounded approximation of that guarantee so a wait
	// that was already accepted still reports the real code.
	exitRetentionTTL = 10 * time.Minute
)

// exitRetention is one remembered exit status. It is written before the
// auto-remove watcher deletes the container record and read only by a wait
// request that was already accepted while the record existed. It is keyed by
// container ID and start generation so a restarted container can never
// inherit a previous exit status, and container names are deliberately not
// used because names can be reused by later containers.
type exitRetention struct {
	ID         string
	Generation int64
	Code       int32
	At         time.Time
}

// rememberExit records the final exit status for a container so an accepted
// wait request cannot observe the record deletion as a zero exit status.
// Explicit removal (DELETE /containers/{id}) does not use this path, so a new
// wait on an explicitly removed container still reports 404.
func (e *Engine) rememberExit(id string, generation int64, code int32) {
	if id == "" {
		return
	}
	now := time.Now()
	e.exitMu.Lock()
	defer e.exitMu.Unlock()
	kept := e.exitHistory[:0]
	for _, entry := range e.exitHistory {
		if now.Sub(entry.At) >= exitRetentionTTL || (entry.ID == id && entry.Generation == generation) {
			continue
		}
		kept = append(kept, entry)
	}
	e.exitHistory = append(kept, exitRetention{ID: id, Generation: generation, Code: code, At: now})
	if len(e.exitHistory) > exitRetentionLimit {
		e.exitHistory = e.exitHistory[len(e.exitHistory)-exitRetentionLimit:]
	}
}

// retainedExit returns the remembered exit status for an exact container ID
// and start generation. It is only consulted by waits that were accepted
// before the record disappeared.
func (e *Engine) retainedExit(id string, generation int64) (int32, bool) {
	if id == "" {
		return 0, false
	}
	now := time.Now()
	e.exitMu.Lock()
	defer e.exitMu.Unlock()
	for i := len(e.exitHistory) - 1; i >= 0; i-- {
		entry := e.exitHistory[i]
		if entry.ID != id || entry.Generation != generation {
			continue
		}
		if now.Sub(entry.At) >= exitRetentionTTL {
			return 0, false
		}
		return entry.Code, true
	}
	return 0, false
}

// retainedExitForID returns the most recent remembered exit status for a
// container ID without requiring the waiter's start generation. This is used
// only by a wait registered with condition=removed: the waiter is accepted
// while a container is Created (generation zero), then a later start and
// auto-remove store the terminal result under generation one. Container IDs
// are never reused, and a fresh wait on a removed container still fails its
// initial findContainer lookup before consulting this store.
func (e *Engine) retainedExitForID(id string) (int32, bool) {
	if id == "" {
		return 0, false
	}
	now := time.Now()
	e.exitMu.Lock()
	defer e.exitMu.Unlock()
	for i := len(e.exitHistory) - 1; i >= 0; i-- {
		entry := e.exitHistory[i]
		if entry.ID != id {
			continue
		}
		if now.Sub(entry.At) >= exitRetentionTTL {
			return 0, false
		}
		return entry.Code, true
	}
	return 0, false
}
