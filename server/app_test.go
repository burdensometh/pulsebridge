package server

import (
	"fmt"
	"pulsebridge/lifecycle"
	"pulsebridge/probe"
	"testing"
	"time"
)

func readyApp(t *testing.T) *App {
	t.Helper()
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := a.Create(CreateRequest{ID: "a", Service: "svc", Address: "127.0.0.1:1", Generation: 1, At: base}); err != nil {
		t.Fatal(err)
	}
	obs := func(kind probe.Kind, seq uint64, at time.Time) {
		_, err := a.Observe(probe.Observation{Instance: "a", Generation: 1, Kind: kind, Sequence: seq, StartedAt: at, FinishedAt: at.Add(time.Millisecond), Success: true})
		if err != nil {
			t.Fatal(err)
		}
	}
	obs(probe.Startup, 1, base.Add(time.Second))
	obs(probe.Startup, 2, base.Add(2*time.Second))
	obs(probe.Readiness, 1, base.Add(3*time.Second))
	obs(probe.Readiness, 2, base.Add(4*time.Second))
	obs(probe.Liveness, 1, base.Add(5*time.Second))
	return a
}
func TestDrainSeparatesNewAndExistingTraffic(t *testing.T) {
	a := readyApp(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c, err := a.OpenConnection("c1", "svc", base.Add(6*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if c.State != "open" {
		t.Fatal(c.State)
	}
	inst, err := a.Terminate(TerminateRequest{ID: "a", Generation: 1, At: base.Add(7 * time.Second), Grace: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.OpenConnection("c2", "svc", base.Add(8*time.Second)); err == nil {
		t.Fatal("new traffic accepted while terminating")
	}
	connections := a.Traffic.List()
	if connections[0].State != "draining" {
		t.Fatalf("existing connection not draining: %+v", connections[0])
	}
	if _, err := a.Advance(inst.GraceDeadline.Add(-time.Nanosecond)); err != nil {
		t.Fatal(err)
	}
	if a.Traffic.List()[0].State == "closed" {
		t.Fatal("closed before grace")
	}
	if _, err := a.Advance(inst.GraceDeadline); err != nil {
		t.Fatal(err)
	}
	if a.Traffic.List()[0].State != "closed" {
		t.Fatal("not closed at deadline")
	}
	got, _ := a.Lifecycle.Get("a")
	if got.Phase != lifecycle.PhaseStopped {
		t.Fatal(got.Phase)
	}
}
func TestOldGenerationObservationCannotRepublish(t *testing.T) {
	a := readyApp(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := a.Create(CreateRequest{ID: "a", Service: "svc", Address: "127.0.0.1:2", Generation: 2, At: base.Add(20 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	_, err := a.Observe(probe.Observation{Instance: "a", Generation: 1, Kind: probe.Readiness, Sequence: 99, StartedAt: base.Add(21 * time.Second), FinishedAt: base.Add(21 * time.Second), Success: true})
	if err == nil {
		t.Fatal("old observation accepted")
	}
	if len(a.Publication.Published("svc")) != 0 {
		t.Fatal("new generation published without probes")
	}
}

func publish(t *testing.T, a *App, id, address string, generation uint64, at time.Time) {
	t.Helper()
	if _, err := a.Create(CreateRequest{ID: id, Service: "svc", Address: address, Generation: generation, At: at}); err != nil {
		t.Fatal(err)
	}
	obs := func(kind probe.Kind, seq uint64, at time.Time) {
		t.Helper()
		_, err := a.Observe(probe.Observation{Instance: id, Generation: generation, Kind: kind, Sequence: seq, StartedAt: at, FinishedAt: at.Add(time.Millisecond), Success: true})
		if err != nil {
			t.Fatal(err)
		}
	}
	obs(probe.Startup, 1, at.Add(time.Second))
	obs(probe.Startup, 2, at.Add(2*time.Second))
	obs(probe.Readiness, 1, at.Add(3*time.Second))
	obs(probe.Readiness, 2, at.Add(4*time.Second))
	obs(probe.Liveness, 1, at.Add(5*time.Second))
}

func TestOpenConnectionRotatesOnlyCurrentPublishedEndpoints(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	publish(t, a, "a", "127.0.0.1:1", 1, base)
	publish(t, a, "b", "127.0.0.1:2", 1, base)
	opens := 0
	open := func(at time.Time) string {
		t.Helper()
		opens++
		c, err := a.OpenConnection(fmt.Sprintf("c%d", opens), "svc", at)
		if err != nil {
			t.Fatal(err)
		}
		return c.Endpoint
	}
	// Sorted round-robin over [svc/a svc/b].
	for k, want := range []string{"svc/a", "svc/b", "svc/a"} {
		if got := open(base.Add(6 * time.Second)); got != want {
			t.Fatalf("open %d = %s, want %s", k, got, want)
		}
	}
	// Withdraw a: it must never be selected again.
	if _, err := a.Terminate(TerminateRequest{ID: "a", Generation: 1, At: base.Add(7 * time.Second), Grace: 5 * time.Second}); err != nil {
		t.Fatal(err)
	}
	for k := 0; k < 3; k++ {
		if got := open(base.Add(8 * time.Second)); got != "svc/b" {
			t.Fatalf("open after withdraw = %s, want svc/b", got)
		}
	}
	// A new generation of a is not selectable until it republishes, and the
	// stale generation must not be served in the meantime.
	if _, err := a.Create(CreateRequest{ID: "a", Service: "svc", Address: "127.0.0.1:3", Generation: 2, At: base.Add(20 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	if got := open(base.Add(21 * time.Second)); got != "svc/b" {
		t.Fatalf("open with stale generation = %s, want svc/b", got)
	}
	// Republish generation 2: a re-enters the rotation without starving b.
	// The cursor has advanced 7 times, so svc/b is next and svc/a follows.
	obs := func(kind probe.Kind, seq uint64, at time.Time) {
		t.Helper()
		if _, err := a.Observe(probe.Observation{Instance: "a", Generation: 2, Kind: kind, Sequence: seq, StartedAt: at, FinishedAt: at.Add(time.Millisecond), Success: true}); err != nil {
			t.Fatal(err)
		}
	}
	obs(probe.Startup, 1, base.Add(21*time.Second))
	obs(probe.Startup, 2, base.Add(22*time.Second))
	obs(probe.Readiness, 1, base.Add(23*time.Second))
	obs(probe.Readiness, 2, base.Add(24*time.Second))
	obs(probe.Liveness, 1, base.Add(25*time.Second))
	if got := open(base.Add(26 * time.Second)); got != "svc/b" {
		t.Fatalf("first pick after republish = %s, want svc/b", got)
	}
	c, err := a.OpenConnection("next", "svc", base.Add(26*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if c.Endpoint != "svc/a" || c.Generation != 2 {
		t.Fatalf("republished pick = %s gen %d, want svc/a gen 2", c.Endpoint, c.Generation)
	}
	if err := a.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestOpenConnectionSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/state.json"
	a, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	publish(t, a, "a", "127.0.0.1:1", 1, base)
	publish(t, a, "b", "127.0.0.1:2", 1, base)
	if c, err := a.OpenConnection("c1", "svc", base.Add(6*time.Second)); err != nil || c.Endpoint != "svc/a" {
		t.Fatalf("first open = %+v, %v", c, err)
	}
	// Reload from the checkpoint: the rotation set is rebuilt and the cursor
	// is preserved, so the next pick continues the same round-robin.
	r, err := LoadOrNew(path)
	if err != nil {
		t.Fatal(err)
	}
	c, err := r.OpenConnection("c2", "svc", base.Add(7*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if c.Endpoint != "svc/b" {
		t.Fatalf("post-restart pick = %s, want svc/b", c.Endpoint)
	}
}
