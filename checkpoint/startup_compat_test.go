package checkpoint

import (
	"bytes"
	"testing"
	"time"

	"pulsebridge/lifecycle"
	"pulsebridge/probe"
	"pulsebridge/qualification"
)

// TestDecodeV2WithoutStartupCheckFields ensures checkpoints written by the
// baseline v2 code (no named startup_checks fields) still load: the evaluator
// stays in legacy single-gate mode.
func TestDecodeV2WithoutStartupCheckFields(t *testing.T) {
	at := time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)
	s := State{
		Version:       CurrentVersion,
		SavedAt:       at,
		Lifecycle:     lifecycle.State{Next: 2, Instances: []lifecycle.Instance{{ID: "a", Service: "svc", Address: "x", Generation: 1, Phase: lifecycle.PhaseRunning, CreatedAt: at, StartedAt: at, LastEventOrdinal: 1}}},
		Probes:        probe.State{Policies: probe.DefaultPolicies(), Instances: []probe.InstanceState{{Instance: "a", Generation: 1, StartedAt: at, Conditions: map[probe.Kind]probe.Condition{probe.Startup: {Known: true, Healthy: true, ConsecutiveSuccess: 2, LastSequence: 2, LastObservation: at}, probe.Readiness: {Known: true, Healthy: true, ConsecutiveSuccess: 2, LastSequence: 2, LastObservation: at}, probe.Liveness: {Known: true, Healthy: true, ConsecutiveSuccess: 1, LastSequence: 1, LastObservation: at}}}}},
		Qualification: qualification.State{Policy: qualification.Policy{MaxObservationAge: 10 * time.Second, RequireLiveness: true}, Next: 2, Decisions: []qualification.Decision{{Instance: "a", Generation: 1, Revision: 1, Eligible: true, Reason: qualification.ReasonEligible, EvaluatedAt: at}}},
	}
	var buf bytes.Buffer
	if err := Encode(&buf, s); err != nil {
		t.Fatal(err)
	}
	// The encoded inner state must not contain the new optional sections.
	if bytes.Contains(buf.Bytes(), []byte("startup_checks")) {
		t.Fatalf("legacy-shaped state should omit startup_checks: %s", buf.String())
	}
	got, err := Decode(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Probes.StartupChecks) != 0 {
		t.Fatalf("legacy checkpoint produced startup config: %+v", got.Probes.StartupChecks)
	}
	if got.Probes.Instances[0].Conditions[probe.Startup].Healthy != true {
		t.Fatal("legacy startup condition not restored")
	}
}
