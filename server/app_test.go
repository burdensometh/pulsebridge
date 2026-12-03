package server

import (
	"errors"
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
		_, err := a.Observe(probe.Observation{Instance: "a", Generation: 1, Session: 1, Kind: kind, Sequence: seq, StartedAt: at, FinishedAt: at.Add(time.Millisecond), Success: true})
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
	_, err := a.Observe(probe.Observation{Instance: "a", Generation: 1, Session: 1, Kind: probe.Readiness, Sequence: 99, StartedAt: base.Add(21 * time.Second), FinishedAt: base.Add(21 * time.Second), Success: true})
	if err == nil {
		t.Fatal("old observation accepted")
	}
	if len(a.Publication.Published("svc")) != 0 {
		t.Fatal("new generation published without probes")
	}
}

func TestProbeSessionTakeoverWithdrawsAndRequalifies(t *testing.T) {
	a := readyApp(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if got := len(a.Publication.Published("svc")); got != 1 {
		t.Fatalf("expected published endpoint, got %d", got)
	}
	st, err := a.Takeover(TakeoverRequest{ID: "a", Generation: 1, Session: 2, At: base.Add(6 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	if st.Session != 2 {
		t.Fatalf("session not advanced: %+v", st)
	}
	if c := st.Conditions[probe.Startup]; c.Healthy || c.ConsecutiveSuccess != 0 {
		t.Fatalf("takeover inherited prior session progress: %+v", c)
	}
	if got := len(a.Publication.Published("svc")); got != 0 {
		t.Fatal("endpoint still published after takeover")
	}
	if d, ok := a.Qualification.Get("a"); !ok || d.Eligible {
		t.Fatalf("instance still eligible after takeover: %+v", d)
	}
	// A late result from the old session must not republish the endpoint.
	_, err = a.Observe(probe.Observation{Instance: "a", Generation: 1, Session: 1, Kind: probe.Liveness, Sequence: 99, StartedAt: base.Add(7 * time.Second), FinishedAt: base.Add(7*time.Second + time.Millisecond), Success: true})
	if !errors.Is(err, probe.ErrStaleSession) {
		t.Fatalf("expected stale session, got %v", err)
	}
	// A session that skipped explicit takeover cannot report either.
	_, err = a.Observe(probe.Observation{Instance: "a", Generation: 1, Session: 3, Kind: probe.Startup, Sequence: 1, StartedAt: base.Add(7 * time.Second), FinishedAt: base.Add(7*time.Second + time.Millisecond), Success: true})
	if !errors.Is(err, probe.ErrSessionNotEstablished) {
		t.Fatalf("expected unestablished session, got %v", err)
	}
	obs := func(kind probe.Kind, seq uint64, at time.Time) {
		_, err := a.Observe(probe.Observation{Instance: "a", Generation: 1, Session: 2, Kind: kind, Sequence: seq, StartedAt: at, FinishedAt: at.Add(time.Millisecond), Success: true})
		if err != nil {
			t.Fatal(err)
		}
	}
	obs(probe.Startup, 1, base.Add(7*time.Second))
	if len(a.Publication.Published("svc")) != 0 {
		t.Fatal("republished before startup threshold")
	}
	obs(probe.Startup, 2, base.Add(8*time.Second))
	obs(probe.Readiness, 1, base.Add(9*time.Second))
	if len(a.Publication.Published("svc")) != 0 {
		t.Fatal("republished before readiness threshold")
	}
	obs(probe.Readiness, 2, base.Add(10*time.Second))
	obs(probe.Liveness, 1, base.Add(11*time.Second))
	if got := len(a.Publication.Published("svc")); got != 1 {
		t.Fatal("did not requalify in new session")
	}
}
