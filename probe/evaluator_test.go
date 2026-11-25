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
		s, err := e.Observe(Observation{Instance: "a", Generation: 2, Kind: k, Sequence: seq, StartedAt: base.Add(time.Duration(seq) * time.Second), FinishedAt: base.Add(time.Duration(seq)*time.Second + time.Millisecond), Success: ok})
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
	_, err = e.Observe(Observation{Instance: "a", Generation: 1, Kind: Startup, Sequence: 99, StartedAt: base, FinishedAt: base, Success: true})
	if !errors.Is(err, ErrStale) {
		t.Fatalf("expected stale, got %v", err)
	}
	_, err = e.Observe(Observation{Instance: "a", Generation: 2, Kind: Readiness, Sequence: 2, StartedAt: base, FinishedAt: base, Success: true})
	if !errors.Is(err, ErrOutOfOrder) {
		t.Fatalf("expected ordering fence, got %v", err)
	}
}
