package probe

import (
	"errors"
	"testing"
	"time"
)

func TestThresholdsAndGenerationFence(t *testing.T) {
	e, err := NewEvaluator(DefaultPolicies())
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := e.Register("a", 2, base); err != nil {
		t.Fatal(err)
	}
	observe := func(k Kind, seq uint64, ok bool) InstanceState {
		s, err := e.Observe(Observation{Instance: "a", Generation: 2, Session: 1, Kind: k, Sequence: seq, StartedAt: base.Add(time.Duration(seq) * time.Second), FinishedAt: base.Add(time.Duration(seq)*time.Second + time.Millisecond), Success: ok})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	if observe(Startup, 1, true).Conditions[Startup].Healthy {
		t.Fatal("startup opened before threshold")
	}
	if !observe(Startup, 2, true).Conditions[Startup].Healthy {
		t.Fatal("startup did not open")
	}
	if observe(Readiness, 1, true).Conditions[Readiness].Healthy {
		t.Fatal("readiness opened before threshold")
	}
	if !observe(Readiness, 2, true).Conditions[Readiness].Healthy {
		t.Fatal("readiness did not open")
	}
	_, err = e.Observe(Observation{Instance: "a", Generation: 1, Session: 1, Kind: Startup, Sequence: 99, StartedAt: base, FinishedAt: base, Success: true})
	if !errors.Is(err, ErrStale) {
		t.Fatalf("expected stale, got %v", err)
	}
	_, err = e.Observe(Observation{Instance: "a", Generation: 2, Session: 1, Kind: Readiness, Sequence: 2, StartedAt: base, FinishedAt: base, Success: true})
	if !errors.Is(err, ErrOutOfOrder) {
		t.Fatalf("expected ordering fence, got %v", err)
	}
}

func TestTakeoverResetsSequenceAndProgress(t *testing.T) {
	e, err := NewEvaluator(DefaultPolicies())
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := e.Register("a", 1, base); err != nil {
		t.Fatal(err)
	}
	ok := func(session, seq uint64, k Kind, at time.Time) InstanceState {
		s, err := e.Observe(Observation{Instance: "a", Generation: 1, Session: session, Kind: k, Sequence: seq, StartedAt: at, FinishedAt: at.Add(time.Millisecond), Success: true})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	ok(1, 1, Startup, base.Add(time.Second))
	if st := ok(1, 2, Startup, base.Add(2*time.Second)); !st.Conditions[Startup].Healthy {
		t.Fatal("startup not healthy before takeover")
	}
	st, err := e.Takeover("a", 1, 2, base.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if st.Session != 2 || !st.SessionStartedAt.Equal(base.Add(3*time.Second)) {
		t.Fatalf("session not advanced: %+v", st)
	}
	if c := st.Conditions[Startup]; c.Known || c.Healthy || c.ConsecutiveSuccess != 0 || c.LastSequence != 0 {
		t.Fatalf("takeover inherited prior session progress: %+v", c)
	}
	// A late result from the superseded session is rejected even with a higher sequence.
	_, err = e.Observe(Observation{Instance: "a", Generation: 1, Session: 1, Kind: Startup, Sequence: 3, StartedAt: base.Add(4 * time.Second), FinishedAt: base.Add(4*time.Second + time.Millisecond), Success: true})
	if !errors.Is(err, ErrStaleSession) {
		t.Fatalf("expected stale session, got %v", err)
	}
	// A session that was never established by takeover cannot report.
	_, err = e.Observe(Observation{Instance: "a", Generation: 1, Session: 3, Kind: Startup, Sequence: 1, StartedAt: base.Add(4 * time.Second), FinishedAt: base.Add(4*time.Second + time.Millisecond), Success: true})
	if !errors.Is(err, ErrSessionNotEstablished) {
		t.Fatalf("expected unestablished session, got %v", err)
	}
	// Observations pre-dating the takeover are stale.
	_, err = e.Observe(Observation{Instance: "a", Generation: 1, Session: 2, Kind: Startup, Sequence: 1, StartedAt: base.Add(2 * time.Second), FinishedAt: base.Add(2*time.Second + time.Millisecond), Success: true})
	if !errors.Is(err, ErrStale) {
		t.Fatalf("expected pre-takeover observation to be stale, got %v", err)
	}
	// The new session restarts its sequence at 1 and must rebuild the threshold.
	if st := ok(2, 1, Startup, base.Add(4*time.Second)); st.Conditions[Startup].Healthy {
		t.Fatal("single success in new session inherited old threshold progress")
	}
	if st := ok(2, 2, Startup, base.Add(5*time.Second)); !st.Conditions[Startup].Healthy {
		t.Fatal("new session did not requalify after threshold")
	}
	// Replaying the same takeover is stale.
	if _, err := e.Takeover("a", 1, 2, base.Add(6*time.Second)); !errors.Is(err, ErrStaleSession) {
		t.Fatalf("expected stale takeover, got %v", err)
	}
	// Takeover must target the live container generation.
	if _, err := e.Takeover("a", 2, 3, base.Add(6*time.Second)); !errors.Is(err, ErrStale) {
		t.Fatalf("expected stale generation, got %v", err)
	}
	// Observations without a session are rejected.
	_, err = e.Observe(Observation{Instance: "a", Generation: 1, Kind: Startup, Sequence: 3, StartedAt: base.Add(6 * time.Second), FinishedAt: base.Add(6*time.Second + time.Millisecond), Success: true})
	if err == nil {
		t.Fatal("observation without session accepted")
	}
}
