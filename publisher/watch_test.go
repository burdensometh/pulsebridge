package publisher

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"pulsebridge/lifecycle"
	"pulsebridge/qualification"
)

var pb04WatchBase = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// pb04ScriptWithdrawRepublish builds the adversarial per-endpoint sequence:
//
//	rev 1: svc/a published
//	rev 2: svc/a withdrawn (termination)
//	rev 3: svc/a republished (same instance generation, eligible again)
//
// plus an unrelated endpoint svc/b published at rev 4 so compaction has
// interleaved history.
func pb04ScriptWithdrawRepublish(t *testing.T) *Catalog {
	t.Helper()
	c := NewCatalog()
	a := lifecycle.Instance{ID: "a", Service: "svc", Address: "127.0.0.1:1", Generation: 1, Phase: lifecycle.PhaseRunning}
	b := lifecycle.Instance{ID: "b", Service: "svc", Address: "127.0.0.1:2", Generation: 1, Phase: lifecycle.PhaseRunning}

	mustApply := func(inst lifecycle.Instance, decisionRev uint64, eligible bool, at time.Time) {
		t.Helper()
		reason := qualification.ReasonEligible
		if !eligible {
			reason = qualification.ReasonReadinessFailed
		}
		ep, changed, err := c.Apply(inst, qualification.Decision{
			Instance: inst.ID, Generation: inst.Generation, Revision: decisionRev,
			Eligible: eligible, Reason: reason, EvaluatedAt: at,
		}, at)
		if err != nil {
			t.Fatalf("Apply %s: %v", inst.ID, err)
		}
		if !changed {
			t.Fatalf("Apply %s did not record a revision", inst.ID)
		}
		_ = ep
	}

	mustApply(a, 10, true, pb04WatchBase) // catalog rev 1: publish a
	if _, changed, err := c.WithdrawInstance("a", 1, "terminating", pb04WatchBase.Add(time.Second)); err != nil || !changed {
		t.Fatalf("withdraw a: changed=%v err=%v", changed, err) // catalog rev 2
	}
	mustApply(a, 11, true, pb04WatchBase.Add(2*time.Second)) // catalog rev 3: republish a
	mustApply(b, 20, true, pb04WatchBase.Add(3*time.Second)) // catalog rev 4: publish b
	return c
}

// pb04ReplayView is a test-local observer materialized state.
type pb04ReplayView struct {
	cursor uint64
	state  map[string]Endpoint
}

func pb04NewReplayView(cursor uint64) *pb04ReplayView {
	return &pb04ReplayView{cursor: cursor, state: map[string]Endpoint{}}
}

func (v *pb04ReplayView) consume(resp WatchResult) {
	v.cursor = ApplyWatchResult(v.state, resp)
}

func TestWatchValidCursorReturnsOnlySubsequentChanges(t *testing.T) {
	c := pb04ScriptWithdrawRepublish(t)

	all := c.Changes(0)
	if len(all) != 4 {
		t.Fatalf("expected 4 changes, got %d", len(all))
	}
	gotRevs := make([]uint64, 0, len(all))
	published := make([]bool, 0, len(all))
	for _, ch := range all {
		gotRevs = append(gotRevs, ch.Revision)
		published = append(published, ch.Endpoint.Published)
	}
	wantRevs := []uint64{1, 2, 3, 4}
	for i := range wantRevs {
		if gotRevs[i] != wantRevs[i] {
			t.Fatalf("revision order = %v, want %v", gotRevs, wantRevs)
		}
	}
	// The headline ordering fact: withdraw (false) at rev2 sits between the
	// initial publish (true, rev1) and the republish (true, rev3).
	wantPub := []bool{true, false, true, true}
	for i := range wantPub {
		if published[i] != wantPub[i] {
			t.Fatalf("published sequence = %v, want %v (withdraw/republish reordered?)", published, wantPub)
		}
	}

	// Cursor 0 with floor 0 is a valid from-start cursor: every change.
	resp := c.Watch(0)
	if resp.Resync {
		t.Fatal("cursor 0 before any compaction must be incremental")
	}
	if len(resp.Changes) != 4 || resp.Cursor != 4 || resp.Floor != 0 || resp.Head != 4 {
		t.Fatalf("unexpected watch(0): %+v", resp)
	}

	// A mid-log cursor returns only later revisions, in order.
	resp = c.Watch(2)
	if resp.Resync {
		t.Fatal("cursor 2 >= floor 0 must stay incremental")
	}
	if len(resp.Changes) != 2 {
		t.Fatalf("watch(2) returned %d changes: %+v", len(resp.Changes), resp.Changes)
	}
	if resp.Changes[0].Revision != 3 || resp.Changes[1].Revision != 4 {
		t.Fatalf("watch(2) revisions = %d,%d", resp.Changes[0].Revision, resp.Changes[1].Revision)
	}
	// The returned cursor is the current head and is immediately reusable.
	if resp.Cursor != c.Head() {
		t.Fatalf("new cursor %d != head %d", resp.Cursor, c.Head())
	}
	again := c.Watch(resp.Cursor)
	if again.Resync || len(again.Changes) != 0 {
		t.Fatalf("watch at head must return empty delta, got resync=%v n=%d", again.Resync, len(again.Changes))
	}
}

func TestWatchBelowFloorReturnsRecomputableSnapshotAndNewCursor(t *testing.T) {
	c := pb04ScriptWithdrawRepublish(t)
	if err := c.CompactThrough(2); err != nil {
		t.Fatal(err)
	}
	if c.Floor() != 2 || c.Head() != 4 {
		t.Fatalf("floor=%d head=%d", c.Floor(), c.Head())
	}
	// Only the suffix (rev 3 republish, rev 4 publish b) remains.
	if got := c.Changes(0); len(got) != 2 || got[0].Revision != 3 {
		t.Fatalf("retained changes wrong: %+v", got)
	}

	for _, stale := range []uint64{0, 1} {
		resp := c.Watch(stale)
		if !resp.Resync {
			t.Fatalf("cursor %d below floor 2 must trigger resync", stale)
		}
		if resp.Cursor != 4 || resp.Head != 4 || resp.Floor != 2 {
			t.Fatalf("resync response cursors wrong: %+v", resp)
		}
		if len(resp.Changes) != 0 {
			t.Fatalf("resync must not also carry deltas, got %d", len(resp.Changes))
		}
		if len(resp.Snapshot) != 2 {
			t.Fatalf("snapshot must cover both endpoints, got %d", len(resp.Snapshot))
		}
		byID := map[string]Endpoint{}
		for _, e := range resp.Snapshot {
			byID[e.ID] = e
		}
		a, ok := byID["svc/a"]
		if !ok {
			t.Fatal("snapshot missing svc/a")
		}
		// The snapshot is recomputed from materialized state: the compacted
		// withdraw must not leave a wrong final order/state.
		if !a.Published || a.Revision != 3 {
			t.Fatalf("svc/a final state wrong after compact: %+v", a)
		}
		if _, ok := byID["svc/b"]; !ok || !byID["svc/b"].Published || byID["svc/b"].Revision != 4 {
			t.Fatalf("svc/b snapshot wrong: %+v", byID["svc/b"])
		}
		// Alias fields must mirror the canonical payload.
		if len(resp.FullSnapshot) != len(resp.Snapshot) || len(resp.Endpoints) != len(resp.Snapshot) {
			t.Fatal("snapshot alias fields not populated")
		}
	}

	// Cursor exactly at the floor is valid: the observer has seen rev2 (the
	// withdraw), so it receives the rev3 republish as a delta in order.
	resp := c.Watch(2)
	if resp.Resync {
		t.Fatal("cursor == floor is a valid cursor")
	}
	if len(resp.Changes) != 2 {
		t.Fatalf("floor-boundary delta returned %d changes", len(resp.Changes))
	}
	if resp.Changes[0].Revision != 3 {
		t.Fatalf("first retained change after floor = rev %d, want 3", resp.Changes[0].Revision)
	}
	if !resp.Changes[0].Endpoint.Published {
		t.Fatal("first retained change after floor must be the republish (published=true)")
	}
	if resp.Changes[1].Revision != 4 {
		t.Fatalf("second retained change = rev %d, want 4", resp.Changes[1].Revision)
	}
}

func TestCompactionAtEveryBoundaryObserverConverges(t *testing.T) {
	// For each compaction floor f in 0..head, every possible starting cursor
	// must let a realistic observer converge to the authoritative catalog
	// state after consuming one Watch response:
	//   - a valid cursor f <= c <= head: the observer already holds the prefix
	//     state as of c (replayed from the full pre-compaction log), and the
	//     response is the ordered suffix delta;
	//   - a stale cursor c < f or a future cursor c > head: the response is a
	//     full snapshot resync.
	for _, floor := range []uint64{0, 1, 2, 3, 4} {
		c := pb04ScriptWithdrawRepublish(t)
		full := c.Changes(0) // complete revision sequence before compaction
		if floor > 0 {
			if err := c.CompactThrough(floor); err != nil {
				t.Fatalf("floor=%d compact: %v", floor, err)
			}
		}
		authoritative := map[string]Endpoint{}
		for _, e := range c.All() {
			authoritative[e.ID] = e
		}
		head := c.Head()
		for cursor := uint64(0); cursor <= head+1; cursor++ {
			v := pb04NewReplayView(cursor)
			valid := cursor >= floor && cursor <= head
			if valid {
				// Seed the observer with exactly the state it would have after
				// applying every revision at or below its cursor.
				for _, ch := range full {
					if ch.Revision <= cursor {
						v.state[ch.Endpoint.ID] = ch.Endpoint
					}
				}
			}
			resp := c.Watch(cursor)
			if valid && resp.Resync {
				t.Fatalf("floor=%d cursor=%d: valid cursor must not resync", floor, cursor)
			}
			if !valid && !resp.Resync {
				t.Fatalf("floor=%d cursor=%d: stale/future cursor must resync", floor, cursor)
			}
			if valid && len(resp.Changes) != int(head-cursor) {
				t.Fatalf("floor=%d cursor=%d: delta has %d changes, want %d",
					floor, cursor, len(resp.Changes), head-cursor)
			}
			v.consume(resp)
			if v.cursor != head {
				t.Fatalf("floor=%d cursor=%d: observer cursor %d != head %d", floor, cursor, v.cursor, head)
			}
			if len(v.state) != len(authoritative) {
				t.Fatalf("floor=%d cursor=%d: view has %d endpoints, want %d (resync=%v)",
					floor, cursor, len(v.state), len(authoritative), resp.Resync)
			}
			for id, want := range authoritative {
				got, ok := v.state[id]
				if !ok {
					t.Fatalf("floor=%d cursor=%d: missing %s", floor, cursor, id)
				}
				if got.Published != want.Published || got.Revision != want.Revision {
					t.Fatalf("floor=%d cursor=%d: %s = (published=%v rev=%d), want (published=%v rev=%d)",
						floor, cursor, id, got.Published, got.Revision, want.Published, want.Revision)
				}
			}
		}
	}
}

func TestWithdrawRepublishOrderSurvivesCompactionAndReplay(t *testing.T) {
	// Dedicated end-to-end observer scenario for the headline requirement:
	// observer O disconnects right after seeing the initial publish (cursor 1);
	// meanwhile withdraw (2), republish (3) happen and history is compacted
	// through 3. Reconnecting with cursor 1 (< floor 3) must yield a snapshot
	// whose svc/a is published at revision 3 — never a collapsed
	// withdraw-after-republish ordering.
	c := pb04ScriptWithdrawRepublish(t)
	v := pb04NewReplayView(1)
	// Observer had consumed only rev 1 (the initial publish of svc/a).
	rev1 := c.Changes(0)[0]
	if rev1.Revision != 1 || !rev1.Endpoint.Published {
		t.Fatalf("test setup: rev1 is not the initial publish: %+v", rev1)
	}
	v.state = map[string]Endpoint{"svc/a": rev1.Endpoint}
	v.cursor = 1

	if err := c.CompactThrough(3); err != nil {
		t.Fatal(err)
	}
	resp := c.Watch(v.cursor)
	if !resp.Resync {
		t.Fatal("stale observer must receive snapshot resync after compaction")
	}
	v.consume(resp)
	ep := v.state["svc/a"]
	if !ep.Published || ep.Revision != 3 {
		t.Fatalf("observer converged to wrong order/state: %+v", ep)
	}
	// From the new cursor, a later genuine withdraw is delivered as delta and
	// the observer flips to withdrawn in the correct order.
	base := pb04WatchBase.Add(10 * time.Second)
	if _, changed, err := c.WithdrawInstance("a", 1, "again-terminating", base); err != nil || !changed {
		t.Fatalf("second withdraw: %v changed=%v", err, changed)
	}
	resp = c.Watch(v.cursor)
	if resp.Resync || len(resp.Changes) != 1 || resp.Changes[0].Revision != 5 {
		t.Fatalf("post-resync delta wrong: resync=%v changes=%+v cursor=%d", resp.Resync, resp.Changes, v.cursor)
	}
	v.consume(resp)
	if v.state["svc/a"].Published {
		t.Fatal("second withdraw must be applied after the snapshot republish")
	}
	if v.cursor != 5 {
		t.Fatalf("observer cursor = %d, want 5", v.cursor)
	}
}

func TestCompactionFloorMonotonicAndBounds(t *testing.T) {
	c := pb04ScriptWithdrawRepublish(t) // head 4
	if err := c.CompactThrough(2); err != nil {
		t.Fatal(err)
	}
	// Equal floor is idempotent.
	if err := c.CompactThrough(2); err != nil {
		t.Fatalf("idempotent compact failed: %v", err)
	}
	// Moving backwards is rejected with the sentinel.
	err := c.CompactThrough(1)
	if !errors.Is(err, ErrFloorRegression) {
		t.Fatalf("expected ErrFloorRegression, got %v", err)
	}
	if !errors.Is(err, ErrCompactionFloorRegression) {
		t.Fatal("long-name alias sentinel must match")
	}
	if c.Floor() != 2 {
		t.Fatalf("floor changed after rejected regression: %d", c.Floor())
	}
	// Beyond head is rejected.
	err = c.CompactThrough(42)
	if !errors.Is(err, ErrCompactBeyondHead) {
		t.Fatalf("expected ErrCompactBeyondHead, got %v", err)
	}
	if c.Floor() != 2 {
		t.Fatalf("floor changed after out-of-range compact: %d", c.Floor())
	}
	// Advance to head; log empties but snapshot still works.
	if err := c.CompactAll(); err != nil {
		t.Fatal(err)
	}
	if c.Floor() != 4 || c.ChangeCount() != 0 {
		t.Fatalf("CompactAll floor=%d count=%d", c.Floor(), c.ChangeCount())
	}
	resp := c.Watch(0)
	if !resp.Resync || len(resp.Snapshot) != 2 {
		t.Fatalf("watch after full compaction must snapshot, got %+v", resp)
	}
	// CompactBefore uses strict-prefix semantics.
	c2 := pb04ScriptWithdrawRepublish(t)
	if err := c2.CompactBefore(3); err != nil { // drop rev 1,2 -> floor 2
		t.Fatal(err)
	}
	if c2.Floor() != 2 {
		t.Fatalf("CompactBefore(3) floor = %d, want 2", c2.Floor())
	}
	if err := c2.CompactBefore(0); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreKeepsFloorAndMonotonicRevision(t *testing.T) {
	c := pb04ScriptWithdrawRepublish(t)
	if _, err := c.CompactThroughReport(2); err != nil {
		t.Fatal(err)
	}
	exported := c.Export()
	if exported.Floor != 2 || exported.Next != 5 || len(exported.Changes) != 2 {
		t.Fatalf("export after compact wrong: %+v", exported)
	}

	restored := NewCatalog()
	if err := restored.Restore(exported); err != nil {
		t.Fatal(err)
	}
	if restored.Floor() != 2 {
		t.Fatalf("restored floor = %d, want 2 (floor regressed across restore)", restored.Floor())
	}
	if restored.Head() != 4 || exported.Next != 5 {
		t.Fatalf("restored head=%d next=%d", restored.Head(), exported.Next)
	}
	// Old cursor still sees the resync snapshot with correct final order.
	resp := restored.Watch(0)
	if !resp.Resync || len(resp.Snapshot) != 2 {
		t.Fatalf("restored watch(0) wrong: %+v", resp)
	}
	// New revisions after restore must continue above the old head.
	a := lifecycle.Instance{ID: "a", Service: "svc", Address: "127.0.0.1:1", Generation: 1, Phase: lifecycle.PhaseRunning}
	ep, changed, err := restored.Apply(a, qualification.Decision{
		Instance: "a", Generation: 1, Revision: 99, Eligible: true,
		Reason: qualification.ReasonEligible, EvaluatedAt: pb04WatchBase.Add(4 * time.Second),
	}, pb04WatchBase.Add(4*time.Second))
	if err != nil || !changed {
		t.Fatalf("post-restore apply: %v changed=%v", err, changed)
	}
	if ep.Revision != 5 {
		t.Fatalf("post-restore revision = %d, want 5 (revision counter regressed)", ep.Revision)
	}
	if restored.Floor() != 2 {
		t.Fatal("new mutation must not move the floor")
	}

	// A checkpoint claiming a floor above any known revision is corrupt.
	bad := exported
	bad.Floor = 99
	if err := NewCatalog().Restore(bad); err == nil {
		t.Fatal("expected restore to reject floor beyond head")
	}

	// Restore into a catalog that already has a newer floor never regresses it.
	later := NewCatalog()
	if err := later.Restore(exported); err != nil {
		t.Fatal(err)
	}
	if err := later.CompactThrough(4); err != nil {
		t.Fatal(err)
	}
	if err := later.Restore(exported); err != nil { // older exported state
		t.Fatal(err)
	}
	if later.Floor() != 4 {
		t.Fatalf("re-restore regressed floor to %d", later.Floor())
	}
}

func TestWatchAndCompactionConcurrent(t *testing.T) {
	c := pb04ScriptWithdrawRepublish(t)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				cursor := uint64((g + i) % 6)
				resp := c.Watch(cursor)
				_ = c.All()
				_ = c.Floor()
				_ = c.Head()
				if resp.Cursor != c.Head() && resp.Cursor != uint64(0) {
					t.Errorf("cursor mismatch: %d vs %d", resp.Cursor, c.Head())
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if err := c.CompactThrough(3); err != nil {
		t.Fatal(err)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			_ = c.Watch(uint64(i % 5))
		}
	}()
	wg.Wait()
	resp := c.Watch(0)
	if !resp.Resync || len(resp.Snapshot) != 2 {
		t.Fatalf("post-concurrency watch wrong: resync=%v snapshot=%d", resp.Resync, len(resp.Snapshot))
	}
}

func TestWatchResultJSONContract(t *testing.T) {
	c := pb04ScriptWithdrawRepublish(t)
	if err := c.CompactThrough(2); err != nil {
		t.Fatal(err)
	}
	resp := c.Watch(0)
	raw := marshalJSON(t, resp)
	// Ensure the canonical JSON keys the HTTP API documents are present and
	// the alias fields carry values.
	for _, key := range []string{`"cursor"`, `"floor"`, `"head"`, `"resync"`, `"snapshot"`} {
		if !strings.Contains(raw, key) {
			t.Fatalf("JSON missing key %s: %s", key, raw)
		}
	}
	if !strings.Contains(raw, `"compaction_floor"`) || !strings.Contains(raw, `"next_cursor"`) {
		t.Fatalf("alias JSON keys missing: %s", raw)
	}
	delta := c.Watch(2)
	rawDelta := marshalJSON(t, delta)
	if !strings.Contains(rawDelta, `"changes"`) || strings.Contains(rawDelta, `"snapshot"`) {
		t.Fatalf("delta response should carry changes and no snapshot: %s", rawDelta)
	}
}

func marshalJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
