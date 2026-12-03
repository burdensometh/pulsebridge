package server

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"pulsebridge/probe"
)

func readyInstance(t *testing.T, a *App, id, addr string, generation uint64, maxConn int, at time.Time) {
	t.Helper()
	if _, err := a.Create(CreateRequest{ID: id, Service: "svc", Address: addr, Generation: generation, MaxConnections: maxConn, At: at}); err != nil {
		t.Fatal(err)
	}
	obs := func(kind probe.Kind, seq uint64, when time.Time) {
		if _, err := a.Observe(probe.Observation{Instance: id, Generation: generation, Kind: kind, Sequence: seq, StartedAt: when, FinishedAt: when.Add(time.Millisecond), Success: true}); err != nil {
			t.Fatal(err)
		}
	}
	obs(probe.Startup, 1, at.Add(time.Second))
	obs(probe.Startup, 2, at.Add(2*time.Second))
	obs(probe.Readiness, 1, at.Add(3*time.Second))
	obs(probe.Readiness, 2, at.Add(4*time.Second))
	obs(probe.Liveness, 1, at.Add(5*time.Second))
}

func TestCapacityEnforcedEndToEndWhileFullEndpointStaysVisible(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	readyInstance(t, a, "a", "127.0.0.1:1", 1, 1, base)
	readyInstance(t, a, "b", "127.0.0.1:2", 1, 1, base.Add(time.Minute))

	c1, err := a.OpenConnection("c1", "svc", base.Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	c2, err := a.OpenConnection("c2", "svc", base.Add(11*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if c1.Instance == c2.Instance {
		t.Fatalf("both connections routed to %s", c1.Instance)
	}
	// Both instances are at capacity: new traffic is refused...
	if _, err := a.OpenConnection("c3", "svc", base.Add(12*time.Second)); err == nil {
		t.Fatal("connection accepted after every endpoint reached capacity")
	}
	// ...but both endpoints remain published, healthy and visible.
	published := a.Publication.Published("svc")
	if len(published) != 2 {
		t.Fatalf("full endpoints disappeared from catalog: %+v", published)
	}
	caps := a.Capacities("svc")
	if len(caps) != 2 {
		t.Fatalf("capacity view missing endpoints: %+v", caps)
	}
	for _, c := range caps {
		if c.Live != 1 || c.Available != 0 || c.MaxConnections != 1 {
			t.Fatalf("unexpected capacity entry: %+v", c)
		}
	}
	// A retried open for the same connection returns the original allocation
	// and does not take a second slot.
	retry, err := a.OpenConnection("c1", "svc", base.Add(13*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if retry.Endpoint != c1.Endpoint {
		t.Fatalf("retry rerouted: %s vs %s", retry.Endpoint, c1.Endpoint)
	}
	// Closing one connection frees exactly that endpoint's slot.
	if _, err := a.CloseConnection("c1", "done", base.Add(14*time.Second)); err != nil {
		t.Fatal(err)
	}
	c3, err := a.OpenConnection("c3", "svc", base.Add(15*time.Second))
	if err != nil {
		t.Fatalf("slot not reused after close: %v", err)
	}
	if c3.Instance != c1.Instance {
		t.Fatalf("freed endpoint not selected: got %s want %s", c3.Instance, c1.Instance)
	}
}

func TestGenerationFenceProtectsNewGenerationSlots(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	readyInstance(t, a, "a", "127.0.0.1:1", 1, 1, base)

	old, err := a.OpenConnection("old", "svc", base.Add(6*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if old.Generation != 1 {
		t.Fatalf("unexpected generation: %d", old.Generation)
	}
	// Generation 2 replaces generation 1 on the same instance id.
	readyInstance(t, a, "a", "127.0.0.1:9", 2, 1, base.Add(time.Hour))
	newConn, err := a.OpenConnection("new", "svc", base.Add(time.Hour+6*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if newConn.Generation != 2 {
		t.Fatalf("connection not pinned to new generation: %+v", newConn)
	}
	if _, err := a.OpenConnection("new2", "svc", base.Add(time.Hour+7*time.Second)); err == nil {
		t.Fatal("new generation accepted past its own limit")
	}
	// The late close of the old-generation connection must not free gen-2 slots.
	if _, err := a.CloseConnection("old", "late close", base.Add(time.Hour+8*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.OpenConnection("new2", "svc", base.Add(time.Hour+9*time.Second)); err == nil {
		t.Fatal("stale-generation close released a new-generation slot")
	}
	for _, c := range a.Capacities("svc") {
		if c.Generation == 2 && (c.Live != 1 || c.Available != 0) {
			t.Fatalf("gen-2 capacity corrupted by old close: %+v", c)
		}
	}
	// The new generation frees its own slot when its own connection closes.
	if _, err := a.CloseConnection("new", "done", base.Add(time.Hour+10*time.Second)); err != nil {
		t.Fatal(err)
	}
	again, err := a.OpenConnection("new2", "svc", base.Add(time.Hour+11*time.Second))
	if err != nil {
		t.Fatalf("gen-2 slot not released by its own close: %v", err)
	}
	if again.Generation != 2 {
		t.Fatalf("reopened connection on wrong generation: %+v", again)
	}
}

func TestCapacitySurvivesCheckpointRestart(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.json")
	a, err := LoadOrNew(statePath)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	readyInstance(t, a, "a", "127.0.0.1:1", 1, 2, base)
	if _, err := a.OpenConnection("c1", "svc", base.Add(6*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.OpenConnection("c2", "svc", base.Add(7*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.OpenConnection("overflow-before-restart", "svc", base.Add(8*time.Second)); err == nil {
		t.Fatal("limit not enforced before restart")
	}
	if _, err := a.CloseConnection("c2", "done", base.Add(9*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(statePath); err != nil {
		t.Fatalf("checkpoint not written: %v", err)
	}

	reloaded, err := LoadOrNew(statePath)
	if err != nil {
		t.Fatal(err)
	}
	caps := reloaded.Capacities("svc")
	if len(caps) != 1 || caps[0].Live != 1 || caps[0].Available != 1 || caps[0].MaxConnections != 2 {
		t.Fatalf("capacity after restart does not match live connections: %+v", caps)
	}
	// One slot remains, then the pool is full again.
	if _, err := reloaded.OpenConnection("c3", "svc", base.Add(10*time.Second)); err != nil {
		t.Fatalf("available slot not usable after restart: %v", err)
	}
	if _, err := reloaded.OpenConnection("c4", "svc", base.Add(11*time.Second)); err == nil {
		t.Fatal("limit not enforced after restart")
	}
	// Replaying a pre-restart connection id stays idempotent across the restart.
	replay, err := reloaded.OpenConnection("c1", "svc", base.Add(12*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if replay.Endpoint != "svc/a" || replay.Generation != 1 {
		t.Fatalf("replay after restart changed allocation: %+v", replay)
	}
	if caps := reloaded.Capacities("svc"); caps[0].Live != 2 {
		t.Fatalf("replay after restart consumed an extra slot: %+v", caps[0])
	}
}

func TestUnlimitedInstancesHaveNoCap(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	readyInstance(t, a, "a", "127.0.0.1:1", 1, 0, base)
	for i := 0; i < 10; i++ {
		id := "c" + string(rune('0'+i))
		if _, err := a.OpenConnection(id, "svc", base.Add(time.Duration(6+i)*time.Second)); err != nil {
			t.Fatalf("unlimited instance rejected connection %d: %v", i, err)
		}
	}
	caps := a.Capacities("svc")
	if caps[0].Live != 10 || caps[0].Available != -1 {
		t.Fatalf("unlimited capacity view wrong: %+v", caps[0])
	}
}
