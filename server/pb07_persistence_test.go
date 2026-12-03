package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"pulsebridge/checkpoint"
	"pulsebridge/probe"
	"pulsebridge/traffic"
)

// pb07ReadyPersistedApp builds an App backed by a real checkpoint file whose
// single instance has completed startup/readiness/liveness and therefore has a
// published endpoint for service "svc".
func pb07ReadyPersistedApp(t *testing.T) (*App, string, time.Time) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state.json")
	a, err := LoadOrNew(path)
	if err != nil {
		t.Fatalf("LoadOrNew: %v", err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := a.Create(CreateRequest{ID: "a", Service: "svc", Address: "127.0.0.1:1", Generation: 1, At: base}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	obs := func(kind probe.Kind, seq uint64, at time.Time) {
		t.Helper()
		if _, err := a.Observe(probe.Observation{Instance: "a", Generation: 1, Kind: kind, Sequence: seq, StartedAt: at, FinishedAt: at.Add(time.Millisecond), Success: true}); err != nil {
			t.Fatalf("Observe %s seq %d: %v", kind, seq, err)
		}
	}
	obs(probe.Startup, 1, base.Add(time.Second))
	obs(probe.Startup, 2, base.Add(2*time.Second))
	obs(probe.Readiness, 1, base.Add(3*time.Second))
	obs(probe.Readiness, 2, base.Add(4*time.Second))
	obs(probe.Liveness, 1, base.Add(5*time.Second))
	if len(a.Publication.Published("svc")) != 1 {
		t.Fatalf("expected one published endpoint, got %+v", a.Publication.Published("svc"))
	}
	return a, path, base
}

func pb07AssertAttempts(t *testing.T, want, got []traffic.Attempt) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("attempt count mismatch: want %d got %d: %+v", len(want), len(got), got)
	}
	for i := range want {
		w, g := want[i], got[i]
		if w.ID != g.ID || w.Service != g.Service || w.Accepted != g.Accepted ||
			w.Endpoint != g.Endpoint || w.Reason != g.Reason || !w.At.Equal(g.At) {
			t.Fatalf("attempt %d mismatch:\nwant %+v\ngot  %+v", i, w, g)
		}
	}
}

// The headline scenario: after the endpoint is withdrawn, a rejected open is
// returned to the caller, recorded exactly once, and survives a full restart.
func TestPB07RejectedAttemptPersistsAcrossRestart(t *testing.T) {
	a, path, base := pb07ReadyPersistedApp(t)

	acceptedAt := base.Add(6 * time.Second)
	c, err := a.OpenConnection("c-ok", "svc", acceptedAt)
	if err != nil {
		t.Fatalf("accepted open failed: %v", err)
	}
	if c.State != traffic.ConnOpen || c.Endpoint != "svc/a" {
		t.Fatalf("unexpected connection: %+v", c)
	}

	if _, err := a.Terminate(TerminateRequest{ID: "a", Generation: 1, At: base.Add(7 * time.Second), Grace: 5 * time.Second}); err != nil {
		t.Fatalf("Terminate: %v", err)
	}

	rejectedAt := base.Add(8 * time.Second)
	_, err = a.OpenConnection("c-bad", "svc", rejectedAt)
	if err == nil || err.Error() != "no published endpoint" {
		t.Fatalf("expected original rejection %q, got %v", "no published endpoint", err)
	}

	attempts := a.Traffic.Attempts()
	if len(attempts) != 2 {
		t.Fatalf("expected exactly two attempts (one accept, one reject), got %d: %+v", len(attempts), attempts)
	}
	if !attempts[0].Accepted || attempts[0].Endpoint != "svc/a" || !attempts[0].At.Equal(acceptedAt) {
		t.Fatalf("accepted attempt wrong: %+v", attempts[0])
	}
	if attempts[1].Accepted || attempts[1].Reason != "no published endpoint" || attempts[1].ID <= attempts[0].ID || !attempts[1].At.Equal(rejectedAt) {
		t.Fatalf("rejected attempt wrong: %+v", attempts[1])
	}

	// The checkpoint file itself must contain the rejection record.
	saved, err := checkpoint.Load(path)
	if err != nil {
		t.Fatalf("checkpoint.Load: %v", err)
	}
	pb07AssertAttempts(t, attempts, saved.Traffic.Attempts)

	// Simulate a service restart: load the checkpoint into a fresh App.
	a2, err := LoadOrNew(path)
	if err != nil {
		t.Fatalf("restart LoadOrNew: %v", err)
	}
	restored := a2.Traffic.Attempts()
	pb07AssertAttempts(t, attempts, restored)

	// The accepted connection and its draining state also survive.
	conns := a2.Traffic.List()
	if len(conns) != 1 || conns[0].ID != "c-ok" || conns[0].State != traffic.ConnDraining {
		t.Fatalf("restored connections wrong: %+v", conns)
	}
}

// Interleaved accepted and rejected attempts must keep their relative order
// and fields across restart, including a duplicate-id rejection that happens
// while the endpoint is still published.
func TestPB07AcceptRejectOrderPreservedAfterRestart(t *testing.T) {
	a, path, base := pb07ReadyPersistedApp(t)

	mustOpen := func(id string, at time.Time) {
		t.Helper()
		if _, err := a.OpenConnection(id, "svc", at); err != nil {
			t.Fatalf("open %s at %s failed: %v", id, at, err)
		}
	}
	mustOpen("c-a", base.Add(6*time.Second))
	mustOpen("c-b", base.Add(6500*time.Millisecond))
	if _, err := a.OpenConnection("c-a", "svc", base.Add(7*time.Second)); err == nil || err.Error() != "connection id already exists" {
		t.Fatalf("expected duplicate-id rejection, got %v", err)
	}
	if _, err := a.Terminate(TerminateRequest{ID: "a", Generation: 1, At: base.Add(8 * time.Second), Grace: 5 * time.Second}); err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	if _, err := a.OpenConnection("c-c", "svc", base.Add(9*time.Second)); err == nil || err.Error() != "no published endpoint" {
		t.Fatalf("expected no-endpoint rejection, got %v", err)
	}

	want := a.Traffic.Attempts()
	wantFlags := []bool{true, true, false, false}
	if len(want) != len(wantFlags) {
		t.Fatalf("expected %d attempts, got %+v", len(wantFlags), want)
	}
	for i, flag := range wantFlags {
		if want[i].Accepted != flag {
			t.Fatalf("attempt %d accepted=%v want %v: %+v", i, want[i].Accepted, flag, want[i])
		}
	}

	a2, err := LoadOrNew(path)
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	got := a2.Traffic.Attempts()
	pb07AssertAttempts(t, want, got)

	// The shared ID counter must continue after the restored records so new
	// attempts never reuse a persisted attempt ID.
	if _, err := a2.OpenConnection("c-after-restart", "svc", base.Add(10*time.Second)); err == nil {
		t.Fatal("expected rejection after withdrawal on restarted app")
	}
	latest := a2.Traffic.Attempts()
	if len(latest) != len(got)+1 || latest[len(latest)-1].ID <= got[len(got)-1].ID {
		t.Fatalf("new attempt ID not monotonic after restore: last=%+v restoredLast=%+v", latest[len(latest)-1], got[len(got)-1])
	}
}

// Over HTTP the rejection keeps its 422 status and reason, and the recorded
// attempt is visible in the snapshot of a restarted process.
func TestPB07HTTPRejectionStays422AndSurvivesRestart(t *testing.T) {
	a, path, base := pb07ReadyPersistedApp(t)
	if _, err := a.Terminate(TerminateRequest{ID: "a", Generation: 1, At: base.Add(7 * time.Second), Grace: 5 * time.Second}); err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	h := NewHTTP(a)

	body, _ := json.Marshal(map[string]string{"service": "svc", "at": base.Add(8 * time.Second).Format(time.RFC3339Nano)})
	req := httptest.NewRequest(http.MethodPost, "/v1/traffic/c-http-bad/open", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 rejection, got %d: %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "no published endpoint") {
		t.Fatalf("rejection body missing reason: %s", w.Body.String())
	}
	if attempts := a.Traffic.Attempts(); len(attempts) != 1 || attempts[0].Accepted {
		t.Fatalf("expected exactly one rejected in-memory attempt, got %+v", attempts)
	}

	a2, err := LoadOrNew(path)
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	h2 := NewHTTP(a2)
	w2 := httptest.NewRecorder()
	h2.ServeHTTP(w2, httptest.NewRequest(http.MethodGet, "/v1/snapshot", nil))
	if w2.Code != http.StatusOK {
		t.Fatalf("snapshot status %d: %s", w2.Code, w2.Body.String())
	}
	var snap checkpoint.State
	if err := json.Unmarshal(w2.Body.Bytes(), &snap); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if len(snap.Traffic.Attempts) != 1 || snap.Traffic.Attempts[0].Accepted || snap.Traffic.Attempts[0].Reason != "no published endpoint" {
		t.Fatalf("restarted snapshot attempts wrong: %+v", snap.Traffic.Attempts)
	}
}

// When the checkpoint write fails on the rejection path the caller gets a
// distinguishable persistence error (not the bare rejection), while the
// attempt remains recorded exactly once in memory and HTTP maps it to 500.
func TestPB07SaveFailureOnRejectionIsDistinguishable(t *testing.T) {
	a, _, base := pb07ReadyPersistedApp(t)
	if _, err := a.Terminate(TerminateRequest{ID: "a", Generation: 1, At: base.Add(7 * time.Second), Grace: 5 * time.Second}); err != nil {
		t.Fatalf("Terminate: %v", err)
	}

	a.InjectSaveFailure(true)
	_, err := a.OpenConnection("c-save-fail", "svc", base.Add(8*time.Second))
	if err == nil {
		t.Fatal("expected save failure error")
	}
	if !errors.Is(err, ErrPersistence) {
		t.Fatalf("error %v is not distinguishable as ErrPersistence", err)
	}
	if !errors.Is(err, ErrSaveFailed) {
		t.Fatalf("error %v does not match ErrSaveFailed alias", err)
	}
	if !strings.Contains(err.Error(), "injected checkpoint failure") {
		t.Fatalf("persistence error should wrap the save cause: %v", err)
	}
	if strings.Contains(err.Error(), "no published endpoint") {
		t.Fatalf("save-failure error should be the distinguishable persistence error, not the rejection: %v", err)
	}

	attempts := a.Traffic.Attempts()
	if len(attempts) != 1 || attempts[0].Accepted || attempts[0].Reason != "no published endpoint" {
		t.Fatalf("attempt must be recorded exactly once despite save failure: %+v", attempts)
	}

	// The HTTP surface reports the persistence failure as 500, distinct from
	// the 422 admission rejection.
	h := NewHTTP(a)
	body, _ := json.Marshal(map[string]string{"service": "svc", "at": base.Add(8500 * time.Millisecond).Format(time.RFC3339Nano)})
	req := httptest.NewRequest(http.MethodPost, "/v1/traffic/c-http-save-fail/open", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 for save failure, got %d: %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "checkpoint persistence failed") {
		t.Fatalf("500 body should identify persistence failure: %s", w.Body.String())
	}
	if got := a.Traffic.Attempts(); len(got) != 2 {
		t.Fatalf("each call must append exactly one attempt, got %d", len(got))
	}

	// Once the fault clears, the rejection is returned to the caller again and
	// the new attempt is persisted normally.
	a.InjectSaveFailure(false)
	_, err = a.OpenConnection("c-after-fault", "svc", base.Add(9*time.Second))
	if err == nil || err.Error() != "no published endpoint" {
		t.Fatalf("expected original rejection after fault cleared, got %v", err)
	}
	if got := a.Traffic.Attempts(); len(got) != 3 || got[2].ID != 3 {
		t.Fatalf("expected third attempt once fault cleared: %+v", got)
	}
}

// A save failure on the accepted path is equally distinguishable.
func TestPB07SaveFailureOnAcceptedOpenIsDistinguishable(t *testing.T) {
	a, _, base := pb07ReadyPersistedApp(t)
	a.InjectSaveFailure(true)

	c, err := a.OpenConnection("c-ok-save-fail", "svc", base.Add(6*time.Second))
	if !errors.Is(err, ErrPersistence) {
		t.Fatalf("expected ErrPersistence, got %v", err)
	}
	if c.ID != "c-ok-save-fail" {
		t.Fatalf("returned connection should be the admitted one: %+v", c)
	}
	attempts := a.Traffic.Attempts()
	if len(attempts) != 1 || !attempts[0].Accepted || attempts[0].ID != 1 {
		t.Fatalf("accepted attempt recorded once in memory: %+v", attempts)
	}
	if conns := a.Traffic.List(); len(conns) != 1 || conns[0].ID != "c-ok-save-fail" {
		t.Fatalf("admitted connection present in memory: %+v", conns)
	}

	h := NewHTTP(a)
	body, _ := json.Marshal(map[string]string{"service": "svc", "at": base.Add(6500 * time.Millisecond).Format(time.RFC3339Nano)})
	req := httptest.NewRequest(http.MethodPost, "/v1/traffic/c-http-ok-fail/open", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d: %s", w.Code, w.Body.String())
	}
}

// A real filesystem failure (checkpoint path is an existing directory, so the
// atomic rename cannot replace it) must also surface as ErrPersistence.
func TestPB07RealDiskSaveFailureIsDistinguishable(t *testing.T) {
	a, _, base := pb07ReadyPersistedApp(t)
	badPath := filepath.Join(t.TempDir(), "state.json")
	if err := os.Mkdir(badPath, 0o755); err != nil {
		t.Fatalf("mkdir bad path: %v", err)
	}
	a.statePath = badPath

	_, err := a.OpenConnection("c-disk-fail", "svc", base.Add(6*time.Second))
	if !errors.Is(err, ErrPersistence) {
		t.Fatalf("expected wrapped ErrPersistence from disk failure, got %v", err)
	}
}
