package checkpoint

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"pulsebridge/probe"
)

func TestLegacyMigrationAndDigest(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var old bytes.Buffer
	if err := WriteLegacyV1(&old, LegacyV1{Version: 1, SavedAt: at, Instances: []LegacyInstance{{ID: "a", Service: "svc", Address: "x", Generation: 1, Running: true, Startup: true, Ready: true, Live: true, ObservedAt: at}}, Endpoints: []LegacyEndpoint{{Service: "svc", Instance: "a", Address: "x", Generation: 1, Published: true}}}); err != nil {
		t.Fatal(err)
	}
	s, err := Decode(bytes.NewReader(old.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if s.Version != CurrentVersion || len(s.Publication.Endpoints) != 1 || !s.Publication.Endpoints[0].Published {
		t.Fatalf("bad migration: %+v", s)
	}
	if got := s.Probes.Instances[0]; got.Session != 1 || !got.SessionStartedAt.Equal(at) {
		t.Fatalf("v1 migration did not establish probe session: %+v", got)
	}
	var current bytes.Buffer
	if err := Encode(&current, s); err != nil {
		t.Fatal(err)
	}
	raw := bytes.Replace(current.Bytes(), []byte("\"service\":\"svc\""), []byte("\"service\":\"svx\""), 1)
	if _, err := Decode(bytes.NewReader(raw)); err == nil {
		t.Fatal("expected tamper rejection")
	}
}

func TestV2CheckpointMigratesProbeSessions(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	st := State{Version: 2, SavedAt: at, Probes: probe.State{Policies: probe.DefaultPolicies(), Instances: []probe.InstanceState{{Instance: "a", Generation: 1, StartedAt: at, Conditions: map[probe.Kind]probe.Condition{probe.Startup: {Known: true, Healthy: true, ConsecutiveSuccess: 2, LastSequence: 7, LastObservation: at, LastTransition: at}}}}}}
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	env := Envelope{Version: 2, SavedAt: at, Digest: hex.EncodeToString(sum[:]), State: raw}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(env); err != nil {
		t.Fatal(err)
	}
	s, err := Decode(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if s.Version != CurrentVersion {
		t.Fatalf("version not migrated: %d", s.Version)
	}
	got := s.Probes.Instances[0]
	if got.Session != 1 || !got.SessionStartedAt.Equal(at) {
		t.Fatalf("session not normalized: %+v", got)
	}
	if got.Conditions[probe.Startup].LastSequence != 7 {
		t.Fatalf("v2 migration rewrote condition progress: %+v", got.Conditions[probe.Startup])
	}
}
