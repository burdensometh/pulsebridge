package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"pulsebridge/checkpoint"
	"pulsebridge/lifecycle"
	"pulsebridge/publisher"
	"pulsebridge/qualification"
)

var pb04WatchTestBase = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// pb04ScriptEndpointSequence installs the withdraw/republish interleaved sequence
// directly into the catalog. Revision assignments are:
// 1 publish svc/a, 2 withdraw svc/a, 3 republish svc/a, 4 publish svc/b.
func pb04ScriptEndpointSequence(t *testing.T, a *App) {
	t.Helper()
	c := a.Publication
	instA := lifecycle.Instance{ID: "a", Service: "svc", Address: "127.0.0.1:1", Generation: 1, Phase: lifecycle.PhaseRunning}
	instB := lifecycle.Instance{ID: "b", Service: "svc", Address: "127.0.0.1:2", Generation: 1, Phase: lifecycle.PhaseRunning}
	pub := func(inst lifecycle.Instance, decisionRev uint64, at time.Time) {
		t.Helper()
		if _, changed, err := c.Apply(inst, qualification.Decision{
			Instance: inst.ID, Generation: inst.Generation, Revision: decisionRev,
			Eligible: true, Reason: qualification.ReasonEligible, EvaluatedAt: at,
		}, at); err != nil || !changed {
			t.Fatalf("publish %s: changed=%v err=%v", inst.ID, changed, err)
		}
	}
	pub(instA, 10, pb04WatchTestBase)
	if _, changed, err := c.WithdrawInstance("a", 1, "terminating", pb04WatchTestBase.Add(time.Second)); err != nil || !changed {
		t.Fatalf("withdraw a: changed=%v err=%v", changed, err)
	}
	pub(instA, 11, pb04WatchTestBase.Add(2*time.Second))
	pub(instB, 20, pb04WatchTestBase.Add(3*time.Second))
}

func pb04DoJSON(t *testing.T, h http.Handler, method, target string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var r *http.Request
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = httptest.NewRequest(method, target, bytes.NewReader(raw))
		r.Header.Set("content-type", "application/json")
	} else {
		r = httptest.NewRequest(method, target, nil)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func pb04DecodeWatch(t *testing.T, w *httptest.ResponseRecorder) publisher.WatchResult {
	t.Helper()
	var resp publisher.WatchResult
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode watch response %s: %v", w.Body.String(), err)
	}
	return resp
}

func TestWatchHTTPCursorDeltaAndResync(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	pb04ScriptEndpointSequence(t, a)
	h := NewHTTP(a)

	// Initial incremental watch from cursor 0 (floor 0): all four revisions.
	w := pb04DoJSON(t, h, http.MethodGet, "/v1/watch?cursor=0", nil)
	if w.Code != 200 {
		t.Fatalf("watch(0) status %d: %s", w.Code, w.Body.String())
	}
	resp := pb04DecodeWatch(t, w)
	if resp.Resync || len(resp.Changes) != 4 || resp.Cursor != 4 || resp.Floor != 0 {
		t.Fatalf("unexpected watch(0) body: %+v", resp)
	}
	if resp.Changes[1].Endpoint.Published != false || resp.Changes[2].Endpoint.Published != true {
		t.Fatalf("HTTP sequence ordering wrong: %s", w.Body.String())
	}

	// Mid-log cursor via the "after" alias and the /v1/endpoints/watch route.
	w = pb04DoJSON(t, h, http.MethodGet, "/v1/endpoints/watch?after=2", nil)
	if w.Code != 200 {
		t.Fatalf("alias watch status %d: %s", w.Code, w.Body.String())
	}
	resp = pb04DecodeWatch(t, w)
	if resp.Resync || len(resp.Changes) != 2 || resp.Changes[0].Revision != 3 {
		t.Fatalf("alias watch wrong: %+v", resp)
	}

	// Compaction through rev 2 via the canonical compact route.
	w = pb04DoJSON(t, h, http.MethodPost, "/v1/compact", map[string]any{"through": 2})
	if w.Code != 200 {
		t.Fatalf("compact status %d: %s", w.Code, w.Body.String())
	}
	var compact publisher.CompactResult
	if err := json.Unmarshal(w.Body.Bytes(), &compact); err != nil {
		t.Fatal(err)
	}
	if compact.Floor != 2 || compact.RemovedChanges != 2 || compact.RetainedChanges != 2 {
		t.Fatalf("compact report wrong: %+v", compact)
	}

	// Stale cursor over HTTP -> resync snapshot + fresh cursor.
	w = pb04DoJSON(t, h, http.MethodGet, "/v1/watch?cursor=1", nil)
	if w.Code != 200 {
		t.Fatalf("stale watch status %d: %s", w.Code, w.Body.String())
	}
	resp = pb04DecodeWatch(t, w)
	if !resp.Resync || resp.Cursor != 4 || len(resp.Snapshot) != 2 {
		t.Fatalf("resync watch wrong: %+v", resp)
	}
	byID := map[string]publisher.Endpoint{}
	for _, e := range resp.Snapshot {
		byID[e.ID] = e
	}
	if !byID["svc/a"].Published || byID["svc/a"].Revision != 3 {
		t.Fatalf("HTTP snapshot lost withdraw/republish order: %+v", byID["svc/a"])
	}

	// Floor-boundary cursor still gets the retained suffix as deltas.
	w = pb04DoJSON(t, h, http.MethodGet, "/v1/publications/watch?cursor=2", nil)
	if w.Code != 200 {
		t.Fatalf("floor watch status %d: %s", w.Code, w.Body.String())
	}
	resp = pb04DecodeWatch(t, w)
	if resp.Resync || len(resp.Changes) != 2 || resp.Changes[0].Revision != 3 {
		t.Fatalf("boundary watch wrong: %+v", resp)
	}
}

func TestWatchHTTPParameterAndMethodErrors(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	pb04ScriptEndpointSequence(t, a)
	h := NewHTTP(a)

	// Non-numeric cursor -> 400.
	w := pb04DoJSON(t, h, http.MethodGet, "/v1/watch?cursor=not-a-number", nil)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("bad cursor status = %d, want 400", w.Code)
	}

	// POST watch with a JSON cursor body is accepted.
	w = pb04DoJSON(t, h, http.MethodPost, "/v1/watch", map[string]any{"cursor": 2})
	if w.Code != 200 {
		t.Fatalf("POST watch status %d: %s", w.Code, w.Body.String())
	}
	resp := pb04DecodeWatch(t, w)
	if resp.Resync || len(resp.Changes) != 2 {
		t.Fatalf("POST watch wrong: %+v", resp)
	}

	// Wrong methods -> 405. (POST /v1/watch is intentionally accepted with a
	// JSON cursor body; DELETE/GET on the watch/compact resources are not.)
	if w := pb04DoJSON(t, h, http.MethodDelete, "/v1/watch", nil); w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE /v1/watch status = %d, want 405", w.Code)
	}
	if w := pb04DoJSON(t, h, http.MethodGet, "/v1/compact", nil); w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /v1/compact status = %d, want 405", w.Code)
	}

	// Compact without any bound -> 400.
	w = pb04DoJSON(t, h, http.MethodPost, "/v1/compact", map[string]any{"unrelated": 1})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("compact without bound status = %d, want 400", w.Code)
	}

	// Floor regression over HTTP -> 400 (floor is already 0 here; compact 2 then 1).
	if w := pb04DoJSON(t, h, http.MethodPost, "/v1/compact", map[string]any{"floor": 2}); w.Code != 200 {
		t.Fatalf("first compact: %d %s", w.Code, w.Body.String())
	}
	w = pb04DoJSON(t, h, http.MethodPost, "/v1/endpoints/compact", map[string]any{"through": 1})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("floor regression status = %d, want 400: %s", w.Code, w.Body.String())
	}
	// Out-of-range bound -> 400.
	w = pb04DoJSON(t, h, http.MethodPost, "/v1/compact", map[string]any{"through": 999})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("beyond-head compact status = %d, want 400", w.Code)
	}

	// Lenient alias field names and string-encoded numbers are accepted.
	w = pb04DoJSON(t, h, http.MethodPost, "/v1/publications/compact", map[string]any{"compacted_through": "4"})
	if w.Code != 200 {
		t.Fatalf("alias compact status %d: %s", w.Code, w.Body.String())
	}
	var compact publisher.CompactResult
	if err := json.Unmarshal(w.Body.Bytes(), &compact); err != nil || compact.Floor != 4 {
		t.Fatalf("alias compact result: %+v err=%v", compact, err)
	}
}

func TestWatchRestartRevisionAndFloorDoNotRegress(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	// --- First process lifetime: build history and compact. ---
	app1, err := LoadOrNew(path)
	if err != nil {
		t.Fatal(err)
	}
	pb04ScriptEndpointSequence(t, app1)
	res, err := app1.Compact(2)
	if err != nil {
		t.Fatalf("compact+persist: %v", err)
	}
	if res.Floor != 2 {
		t.Fatalf("compact floor = %d, want 2", res.Floor)
	}

	// The checkpoint file must carry the floor in the publication section.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"floor":2`) {
		t.Fatalf("checkpoint does not persist floor: %s", raw)
	}
	st, err := checkpoint.Load(path)
	if err != nil {
		t.Fatalf("checkpoint.Load after compact: %v", err)
	}
	if st.Publication.Floor != 2 || st.Publication.Next != 5 {
		t.Fatalf("persisted publication state floor=%d next=%d", st.Publication.Floor, st.Publication.Next)
	}

	// --- Restart: load the checkpoint into a fresh App. ---
	app2, err := LoadOrNew(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := app2.Publication.Floor(); got != 2 {
		t.Fatalf("after restart floor = %d, want 2 (floor regressed)", got)
	}
	if got := app2.Publication.Head(); got != 4 {
		t.Fatalf("after restart head = %d, want 4 (revisions regressed)", got)
	}
	// A stale observer reconnecting after restart gets the snapshot protocol.
	resp := app2.Watch(0)
	if !resp.Resync || resp.Cursor != 4 || len(resp.Snapshot) != 2 {
		t.Fatalf("post-restart watch(0) wrong: %+v", resp)
	}
	byID := map[string]publisher.Endpoint{}
	for _, e := range resp.Snapshot {
		byID[e.ID] = e
	}
	if !byID["svc/a"].Published || byID["svc/a"].Revision != 3 {
		t.Fatalf("post-restart snapshot ordering wrong: %+v", byID["svc/a"])
	}
	// A valid cursor at the floor still works after restart.
	resp = app2.Watch(2)
	if resp.Resync || len(resp.Changes) != 2 {
		t.Fatalf("post-restart floor delta wrong: %+v", resp)
	}

	// --- Continued operation after restart must allocate revisions above 4. ---
	instC := lifecycle.Instance{ID: "c", Service: "svc", Address: "127.0.0.1:3", Generation: 1, Phase: lifecycle.PhaseRunning}
	ep, changed, err := app2.Publication.Apply(instC, qualification.Decision{
		Instance: "c", Generation: 1, Revision: 30, Eligible: true,
		Reason: qualification.ReasonEligible, EvaluatedAt: pb04WatchTestBase.Add(4 * time.Second),
	}, pb04WatchTestBase.Add(4*time.Second))
	if err != nil || !changed {
		t.Fatalf("post-restart apply: changed=%v err=%v", changed, err)
	}
	if ep.Revision != 5 {
		t.Fatalf("post-restart new revision = %d, want 5 (revision counter regressed)", ep.Revision)
	}
	if err := app2.persist(pb04WatchTestBase.Add(4 * time.Second)); err != nil {
		t.Fatalf("persist after continued write: %v", err)
	}

	// --- Second restart: floor still 2, head now 5; nothing rolled back. ---
	app3, err := LoadOrNew(path)
	if err != nil {
		t.Fatal(err)
	}
	if app3.Publication.Floor() != 2 {
		t.Fatalf("second restart floor = %d, want 2", app3.Publication.Floor())
	}
	if app3.Publication.Head() != 5 {
		t.Fatalf("second restart head = %d, want 5", app3.Publication.Head())
	}
	resp = app3.Watch(1) // still below floor 2
	if !resp.Resync || resp.Cursor != 5 || len(resp.Snapshot) != 3 {
		t.Fatalf("second restart stale watch wrong: %+v", resp)
	}
	snap := map[string]publisher.Endpoint{}
	for _, e := range resp.Snapshot {
		snap[e.ID] = e
	}
	if !snap["svc/c"].Published || snap["svc/c"].Revision != 5 {
		t.Fatalf("new endpoint missing from post-restart snapshot: %+v", snap["svc/c"])
	}
	if !snap["svc/a"].Published || snap["svc/a"].Revision != 3 {
		t.Fatalf("withdraw/republish order lost across restarts: %+v", snap["svc/a"])
	}
}

func TestWatchWithRealPublicationFlow(t *testing.T) {
	a := readyApp(t) // drives svc/a through probes to an eligible published state
	h := NewHTTP(a)

	w := pb04DoJSON(t, h, http.MethodGet, "/v1/watch?cursor=0", nil)
	if w.Code != 200 {
		t.Fatalf("watch status %d: %s", w.Code, w.Body.String())
	}
	resp := pb04DecodeWatch(t, w)
	if resp.Resync || len(resp.Changes) == 0 {
		t.Fatalf("real-flow watch should return changes: %+v", resp)
	}
	var lastA publisher.Change
	foundA := false
	prev := uint64(0)
	for _, ch := range resp.Changes {
		if ch.Revision <= prev {
			t.Fatalf("changes not ascending at rev %d after %d", ch.Revision, prev)
		}
		prev = ch.Revision
		if ch.Endpoint.ID == "svc/a" {
			lastA = ch
			foundA = true
		}
	}
	if !foundA || !lastA.Endpoint.Published {
		t.Fatalf("real flow final svc/a change not published: found=%v last=%+v", foundA, lastA)
	}
	head := a.Publication.Head()

	// Compact everything except the final revision: cursor head-1 is valid and
	// returns exactly the last change; cursor 0 then resyncs to the snapshot.
	res, err := a.Compact(head - 1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Floor != head-1 {
		t.Fatalf("floor = %d want %d", res.Floor, head-1)
	}
	w = pb04DoJSON(t, h, http.MethodGet, "/v1/watch?cursor="+strconv.FormatUint(head-1, 10), nil)
	resp = pb04DecodeWatch(t, w)
	if resp.Resync || len(resp.Changes) != 1 || resp.Changes[0].Revision != head {
		t.Fatalf("boundary delta after real-flow compact wrong: %+v", resp)
	}
	w = pb04DoJSON(t, h, http.MethodGet, "/v1/watch?cursor=0", nil)
	resp = pb04DecodeWatch(t, w)
	if !resp.Resync || resp.Cursor != head {
		t.Fatalf("stale watch after compact should snapshot to head %d: %+v", head, resp)
	}
}

// TestWatchFullCompactionAcrossRestart covers the extreme boundary: the floor
// equals head and the retained change log is empty. After restart the floor and
// revision counter must survive, the resync snapshot must still carry the
// correct withdraw-then-republish final state, and the next revision must not
// be reused.
func TestWatchFullCompactionAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	app1, err := LoadOrNew(path)
	if err != nil {
		t.Fatal(err)
	}
	pb04ScriptEndpointSequence(t, app1) // head 4: a publish/withdraw/republish, b publish
	res, err := app1.CompactAll()
	if err != nil {
		t.Fatal(err)
	}
	if res.Floor != 4 || res.Head != 4 || res.RetainedChanges != 0 {
		t.Fatalf("CompactAll report wrong: %+v", res)
	}

	app2, err := LoadOrNew(path)
	if err != nil {
		t.Fatal(err)
	}
	if f, h := app2.Publication.Floor(), app2.Publication.Head(); f != 4 || h != 4 {
		t.Fatalf("after full compaction restart floor=%d head=%d, want 4/4", f, h)
	}
	if n := app2.Publication.ChangeCount(); n != 0 {
		t.Fatalf("retained changes after restart = %d, want 0", n)
	}
	resp := app2.Watch(0)
	if !resp.Resync || resp.Cursor != 4 || len(resp.Snapshot) != 2 {
		t.Fatalf("full-compaction restart watch wrong: %+v", resp)
	}
	snap := map[string]publisher.Endpoint{}
	for _, e := range resp.Snapshot {
		snap[e.ID] = e
	}
	if !snap["svc/a"].Published || snap["svc/a"].Revision != 3 {
		t.Fatalf("withdraw/republish collapsed wrongly after full compaction+restart: %+v", snap["svc/a"])
	}
	if !snap["svc/b"].Published || snap["svc/b"].Revision != 4 {
		t.Fatalf("svc/b wrong after full compaction+restart: %+v", snap["svc/b"])
	}

	// A further publish after restart allocates revision 5, never reusing 4.
	inst := lifecycle.Instance{ID: "a", Service: "svc", Address: "127.0.0.1:1", Generation: 1, Phase: lifecycle.PhaseRunning}
	ep, changed, err := app2.Publication.Apply(inst, qualification.Decision{
		Instance: "a", Generation: 1, Revision: 40, Eligible: true,
		Reason: qualification.ReasonEligible, EvaluatedAt: pb04WatchTestBase.Add(5 * time.Second),
	}, pb04WatchTestBase.Add(5*time.Second))
	if err != nil || !changed || ep.Revision != 5 {
		t.Fatalf("post full-compaction apply: ep=%+v changed=%v err=%v", ep, changed, err)
	}
	if _, err := app2.Compact(5); err != nil {
		t.Fatalf("re-compact after continued write: %v", err)
	}

	app3, err := LoadOrNew(path)
	if err != nil {
		t.Fatal(err)
	}
	if f, h := app3.Publication.Floor(), app3.Publication.Head(); f != 5 || h != 5 {
		t.Fatalf("final restart floor=%d head=%d, want 5/5", f, h)
	}
	resp = app3.Watch(3) // 3 < floor 5 -> snapshot
	if !resp.Resync || resp.Cursor != 5 {
		t.Fatalf("final watch wrong: %+v", resp)
	}
	for _, e := range resp.Snapshot {
		if e.ID == "svc/a" && (!e.Published || e.Revision != 5) {
			t.Fatalf("final svc/a state wrong: %+v", e)
		}
	}
}
