package publisher

import (
	"errors"
	"fmt"
	"sort"
)

// Compaction errors. Callers can use errors.Is to distinguish a client
// supplied cursor/bound that is out of the retained revision window.
var (
	// ErrFloorRegression is returned when compaction is asked to move the
	// compaction lower bound below its current value. The floor is monotonic
	// for the lifetime of the catalog and across restart.
	ErrFloorRegression = errors.New("publisher: compaction floor cannot move backwards")
	// ErrCompactBeyondHead is returned when compaction reaches a revision that
	// has never been assigned.
	ErrCompactBeyondHead = errors.New("publisher: compaction through revision beyond head")

	// ErrCompactionFloorRegression / ErrCompactionBeyondHead are long-name
	// aliases for the same sentinel errors.
	ErrCompactionFloorRegression = ErrFloorRegression
	ErrCompactionBeyondHead      = ErrCompactBeyondHead
)

// WatchResult is the answer to a cursor-based endpoint watch poll.
//
// The watch cursor is the revision of the last change the observer has
// applied (the same space as Change.Revision and Catalog.Changes).
//
//   - When the supplied cursor is inside the retained window
//     (Floor <= cursor <= Head), Resync is false and Changes holds exactly
//     the revisions strictly greater than the cursor, in ascending order.
//   - When the cursor is older than the compaction floor (or otherwise
//     unusable), Resync is true: Snapshot is a recomputable, fully materialized
//     view of every endpoint at Head and Changes is empty. The observer must
//     replace its local state with Snapshot and continue from Cursor, which
//     is always the current Head and therefore a valid cursor.
//
// The duplicate JSON/Go fields (NextCursor, CompactionFloor, Endpoints,
// Events, ...) are compatibility aliases for the canonical fields; they carry
// the same values.
type WatchResult struct {
	Cursor          uint64     `json:"cursor"`
	NextCursor      uint64     `json:"next_cursor,omitempty"`
	Floor           uint64     `json:"floor"`
	CompactionFloor uint64     `json:"compaction_floor,omitempty"`
	CompactFloor    uint64     `json:"compact_floor,omitempty"`
	Head            uint64     `json:"head"`
	Resync          bool       `json:"resync"`
	Snapshot        []Endpoint `json:"snapshot,omitempty"`
	FullSnapshot    []Endpoint `json:"full_snapshot,omitempty"`
	Endpoints       []Endpoint `json:"endpoints,omitempty"`
	Changes         []Change   `json:"changes,omitempty"`
	Events          []Change   `json:"events,omitempty"`
	Updates         []Change   `json:"updates,omitempty"`
}

// WatchResponse is an alias for WatchResult.
type WatchResponse = WatchResult

// CompactResult reports what a compaction did.
type CompactResult struct {
	RequestedThrough uint64 `json:"through"`
	Floor            uint64 `json:"floor"`
	CompactionFloor  uint64 `json:"compaction_floor"`
	Head             uint64 `json:"head"`
	RemovedChanges   int    `json:"removed_changes"`
	RetainedChanges  int    `json:"retained_changes"`
}

// Head returns the latest assigned endpoint revision (0 when no change has
// ever been recorded). Revisions are dense: every revision from 1 to Head was
// assigned exactly once.
func (c *Catalog) Head() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.next - 1
}

// Floor returns the persisted compaction lower bound: the highest revision
// whose change records have been compacted away. Revisions at or below Floor
// are not available through Watch/Changes; the materialized endpoint map
// already contains their effect.
func (c *Catalog) Floor() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.floor
}

// CompactionFloor is an alias for Floor.
func (c *Catalog) CompactionFloor() uint64 { return c.Floor() }

// CompactedThrough is an alias for Floor.
func (c *Catalog) CompactedThrough() uint64 { return c.Floor() }

// ChangeCount returns the number of change records still retained in the
// log (compacted records are excluded).
func (c *Catalog) ChangeCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.changes)
}

// Snapshot returns the full materialized endpoint view sorted by ID. It is the
// same recomputable view returned in a Watch resync response.
func (c *Catalog) Snapshot() []Endpoint { return c.All() }

// Watch returns the changes an observer is missing after cursor. See
// WatchResult for the delta-versus-resync contract. The read is linearizable
// with respect to Catalog mutations: the snapshot/cursor pair is taken under
// one read lock.
func (c *Catalog) Watch(cursor uint64) WatchResult {
	c.mu.RLock()
	defer c.mu.RUnlock()

	head := c.next - 1
	floor := c.floor
	res := WatchResult{
		Cursor:          head,
		NextCursor:      head,
		Floor:           floor,
		CompactionFloor: floor,
		CompactFloor:    floor,
		Head:            head,
	}

	// A cursor below the compaction lower bound refers to revisions whose
	// records no longer exist. A cursor above head can only come from a
	// divergent/future timeline. In both cases the observer cannot reconstruct
	// the missing tail from the log, so hand it a recomputable full snapshot
	// at the current head plus a fresh valid cursor.
	if cursor < floor || cursor > head {
		snap := c.snapshotLocked()
		res.Resync = true
		res.Snapshot = snap
		res.FullSnapshot = snap
		res.Endpoints = snap
		return res
	}

	changes := make([]Change, 0)
	for _, ch := range c.changes {
		if ch.Revision > cursor {
			changes = append(changes, ch)
		}
	}
	res.Changes = changes
	res.Events = changes
	res.Updates = changes
	return res
}

// WatchSince is an alias for Watch.
func (c *Catalog) WatchSince(cursor uint64) WatchResult { return c.Watch(cursor) }

// WatchChanges is an alias for Watch.
func (c *Catalog) WatchChanges(cursor uint64) WatchResult { return c.Watch(cursor) }

// Poll is an alias for Watch, naming the observer polling operation.
func (c *Catalog) Poll(cursor uint64) WatchResult { return c.Watch(cursor) }

// snapshotLocked returns the full materialized endpoint view sorted by ID.
// Caller must hold c.mu (read or write).
func (c *Catalog) snapshotLocked() []Endpoint {
	out := make([]Endpoint, 0, len(c.endpoints))
	for _, e := range c.endpoints {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// CompactThrough discards retained change records with Revision <= through
// and advances the compaction lower bound to through.
//
// The endpoint map is the materialized state and is never rebuilt or
// renumbered here, so a withdrawal followed by a republish of the same
// endpoint keeps its true order and final state. The floor is monotonic:
// compacting at or below the current floor is a no-op for equal values and
// returns ErrFloorRegression for smaller values. through must not exceed
// Head.
func (c *Catalog) CompactThrough(through uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	head := c.next - 1
	if through > head {
		return fmt.Errorf("%w: through=%d head=%d", ErrCompactBeyondHead, through, head)
	}
	if through < c.floor {
		return fmt.Errorf("%w: floor=%d requested=%d", ErrFloorRegression, c.floor, through)
	}
	if through == c.floor {
		return nil
	}
	kept := make([]Change, 0, len(c.changes))
	for _, ch := range c.changes {
		if ch.Revision > through {
			kept = append(kept, ch)
		}
	}
	c.changes = kept
	c.floor = through
	return nil
}

// Compact is an alias for CompactThrough.
func (c *Catalog) Compact(through uint64) error { return c.CompactThrough(through) }

// CompactTo is an alias for CompactThrough.
func (c *Catalog) CompactTo(through uint64) error { return c.CompactThrough(through) }

// CompactUpTo is an alias for CompactThrough.
func (c *Catalog) CompactUpTo(through uint64) error { return c.CompactThrough(through) }

// CompactBefore discards change records with Revision strictly less than
// before (equivalently CompactThrough(before-1)). It is the conventional
// "drop the prefix before offset" compaction entry point.
func (c *Catalog) CompactBefore(before uint64) error {
	if before == 0 {
		return nil
	}
	return c.CompactThrough(before - 1)
}

// CompactAll compacts every retained change record, advancing the floor to
// Head. The materialized endpoint view remains available for resync snapshots.
func (c *Catalog) CompactAll() error { return c.CompactThrough(c.Head()) }

// AdvanceFloor is an alias for CompactThrough emphasizing the monotonic
// compaction lower-bound update.
func (c *Catalog) AdvanceFloor(through uint64) error { return c.CompactThrough(through) }

// CompactLog / Prune are aliases for CompactThrough.
func (c *Catalog) CompactLog(through uint64) error { return c.CompactThrough(through) }
func (c *Catalog) Prune(through uint64) error      { return c.CompactThrough(through) }

// CompactThroughReport performs CompactThrough and returns a report describing
// the resulting floor/head and how many records were removed and retained.
func (c *Catalog) CompactThroughReport(through uint64) (CompactResult, error) {
	c.mu.Lock()
	head := c.next - 1
	if through > head {
		c.mu.Unlock()
		return CompactResult{}, fmt.Errorf("%w: through=%d head=%d", ErrCompactBeyondHead, through, head)
	}
	if through < c.floor {
		floor := c.floor
		c.mu.Unlock()
		return CompactResult{}, fmt.Errorf("%w: floor=%d requested=%d", ErrFloorRegression, floor, through)
	}
	removed := 0
	if through > c.floor {
		kept := make([]Change, 0, len(c.changes))
		for _, ch := range c.changes {
			if ch.Revision > through {
				kept = append(kept, ch)
			}
		}
		removed = len(c.changes) - len(kept)
		c.changes = kept
		c.floor = through
	}
	floor := c.floor
	retained := len(c.changes)
	c.mu.Unlock()
	return CompactResult{
		RequestedThrough: through,
		Floor:            floor,
		CompactionFloor:  floor,
		Head:             head,
		RemovedChanges:   removed,
		RetainedChanges:  retained,
	}, nil
}

// ApplyWatchResult folds a WatchResult into a materialized observer view.
// A resync replaces the view wholesale with the snapshot; a delta applies
// each change's full endpoint value in revision order, so last-write-wins
// reproduces the authoritative state (including withdraw-then-republish).
// It returns the cursor the observer should persist for the next poll.
func ApplyWatchResult(view map[string]Endpoint, resp WatchResult) uint64 {
	if resp.Resync {
		for k := range view {
			delete(view, k)
		}
		for _, e := range resp.Snapshot {
			view[e.ID] = e
		}
		return resp.Cursor
	}
	for _, ch := range resp.Changes {
		view[ch.Endpoint.ID] = ch.Endpoint
	}
	return resp.Cursor
}
