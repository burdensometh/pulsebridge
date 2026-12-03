package server

import (
	"time"

	"pulsebridge/publisher"
)

// Watch answers a cursor-based endpoint watch poll under the App lock so the
// read is serialized with every mutating operation. See publisher.WatchResult
// for the delta-versus-snapshot-resync contract.
func (a *App) Watch(cursor uint64) publisher.WatchResult {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.Publication.Watch(cursor)
}

// WatchEndpoints is an alias for Watch.
func (a *App) WatchEndpoints(cursor uint64) publisher.WatchResult { return a.Watch(cursor) }

// Compact advances the endpoint revision compaction floor to through and
// immediately persists the checkpoint. Persisting the floor (and the
// monotonic revision counter) is what guarantees that a restart cannot move
// either backwards.
func (a *App) Compact(through uint64) (publisher.CompactResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	res, err := a.Publication.CompactThroughReport(through)
	if err != nil {
		return publisher.CompactResult{}, err
	}
	if err := a.persist(time.Now().UTC()); err != nil {
		return res, err
	}
	return res, nil
}

// CompactPublication is an alias for Compact.
func (a *App) CompactPublication(through uint64) (publisher.CompactResult, error) {
	return a.Compact(through)
}

// CompactAll compacts every retained endpoint change and persists.
func (a *App) CompactAll() (publisher.CompactResult, error) {
	return a.Compact(a.Publication.Head())
}
