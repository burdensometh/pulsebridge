package checkpoint

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"pulsebridge/lifecycle"
	"pulsebridge/probe"
	"pulsebridge/publisher"
	"pulsebridge/qualification"
	"pulsebridge/traffic"
)

const CurrentVersion = 3

type State struct {
	Version       int                 `json:"version"`
	SavedAt       time.Time           `json:"saved_at"`
	Lifecycle     lifecycle.State     `json:"lifecycle"`
	Probes        probe.State         `json:"probes"`
	Qualification qualification.State `json:"qualification"`
	Publication   publisher.State     `json:"publication"`
	Traffic       traffic.State       `json:"traffic"`
}

type Envelope struct {
	Version int             `json:"version"`
	SavedAt time.Time       `json:"saved_at"`
	Digest  string          `json:"digest"`
	State   json.RawMessage `json:"state"`
}

type LegacyV1 struct {
	Version   int              `json:"version"`
	SavedAt   time.Time        `json:"saved_at"`
	Instances []LegacyInstance `json:"instances"`
	Endpoints []LegacyEndpoint `json:"endpoints"`
}
type LegacyInstance struct {
	ID         string    `json:"id"`
	Service    string    `json:"service"`
	Address    string    `json:"address"`
	Generation uint64    `json:"generation"`
	Running    bool      `json:"running"`
	Startup    bool      `json:"startup"`
	Ready      bool      `json:"ready"`
	Live       bool      `json:"live"`
	ObservedAt time.Time `json:"observed_at"`
}
type LegacyEndpoint struct {
	Service    string `json:"service"`
	Instance   string `json:"instance"`
	Address    string `json:"address"`
	Generation uint64 `json:"generation"`
	Published  bool   `json:"published"`
}

func Encode(w io.Writer, s State) error {
	if s.Version == 0 {
		s.Version = CurrentVersion
	}
	if s.Version != CurrentVersion {
		return fmt.Errorf("unsupported write version %d", s.Version)
	}
	if s.SavedAt.IsZero() {
		return errors.New("saved_at is required")
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(raw)
	env := Envelope{Version: CurrentVersion, SavedAt: s.SavedAt, Digest: hex.EncodeToString(sum[:]), State: raw}
	enc := json.NewEncoder(w)
	return enc.Encode(env)
}

func Decode(r io.Reader) (State, error) {
	raw, err := io.ReadAll(io.LimitReader(r, 64<<20))
	if err != nil {
		return State{}, err
	}
	var head struct {
		Version int             `json:"version"`
		Digest  string          `json:"digest"`
		State   json.RawMessage `json:"state"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return State{}, fmt.Errorf("decode checkpoint: %w", err)
	}
	if head.Version == 1 && len(head.State) == 0 {
		var old LegacyV1
		if err := json.Unmarshal(raw, &old); err != nil {
			return State{}, err
		}
		return migrateV1(old)
	}
	// Version 2 checkpoints predate probe sessions and are migrated in memory.
	if head.Version != 2 && head.Version != CurrentVersion {
		return State{}, fmt.Errorf("unsupported checkpoint version %d", head.Version)
	}
	sum := sha256.Sum256(head.State)
	if !bytes.Equal([]byte(head.Digest), []byte(hex.EncodeToString(sum[:]))) {
		return State{}, errors.New("checkpoint digest mismatch")
	}
	var s State
	if err := json.Unmarshal(head.State, &s); err != nil {
		return State{}, err
	}
	if head.Version == 2 {
		if err := migrateV2(&s); err != nil {
			return State{}, err
		}
	}
	if s.Version != CurrentVersion {
		return State{}, errors.New("inner checkpoint version mismatch")
	}
	return s, nil
}

func Save(path string, s State) error {
	if path == "" {
		return errors.New("checkpoint path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := Encode(&buf, s); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".pulsebridge-*.tmp")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if err := tmp.Chmod(0600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(buf.Bytes()); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	if dir, err := os.Open(filepath.Dir(path)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}
func Load(path string) (State, error) {
	f, err := os.Open(path)
	if err != nil {
		return State{}, err
	}
	defer f.Close()
	return Decode(f)
}

func migrateV2(s *State) error {
	if s.Version != 2 {
		return errors.New("inner checkpoint version mismatch")
	}
	for i := range s.Probes.Instances {
		inst := &s.Probes.Instances[i]
		if inst.Session == 0 {
			inst.Session = 1
		}
		if inst.SessionStartedAt.IsZero() {
			inst.SessionStartedAt = inst.StartedAt
		}
	}
	s.Version = CurrentVersion
	return nil
}

func migrateV1(old LegacyV1) (State, error) {
	if old.Version != 1 {
		return State{}, errors.New("legacy checkpoint is not version 1")
	}
	policies := probe.DefaultPolicies()
	out := State{Version: CurrentVersion, SavedAt: old.SavedAt, Probes: probe.State{Policies: policies}, Qualification: qualification.State{Policy: qualification.Policy{MaxObservationAge: 10 * time.Second, RequireLiveness: true}, Next: 1}, Publication: publisher.State{Next: 1}, Lifecycle: lifecycle.State{Next: 1}, Traffic: traffic.State{Next: 1, Cursor: map[string]int{}}}
	var ordinal, revision uint64 = 1, 1
	for _, v := range old.Instances {
		if v.ID == "" || v.Generation == 0 {
			return State{}, errors.New("invalid v1 instance")
		}
		phase := lifecycle.PhasePending
		if v.Running {
			phase = lifecycle.PhaseRunning
		}
		li := lifecycle.Instance{ID: v.ID, Service: v.Service, Address: v.Address, Generation: v.Generation, Phase: phase, CreatedAt: v.ObservedAt, StartedAt: v.ObservedAt, LastEventOrdinal: ordinal}
		out.Lifecycle.Instances = append(out.Lifecycle.Instances, li)
		out.Lifecycle.Events = append(out.Lifecycle.Events, lifecycle.Event{Ordinal: ordinal, Kind: lifecycle.EventStarted, Instance: v.ID, Generation: v.Generation, At: v.ObservedAt})
		ordinal++
		conds := map[probe.Kind]probe.Condition{}
		vals := map[probe.Kind]bool{probe.Startup: v.Startup, probe.Readiness: v.Ready, probe.Liveness: v.Live}
		for k, ok := range vals {
			conds[k] = probe.Condition{Known: true, Healthy: ok, ConsecutiveSuccess: btoi(ok), ConsecutiveFailure: btoi(!ok), LastSequence: 1, LastObservation: v.ObservedAt, LastTransition: v.ObservedAt}
		}
		out.Probes.Instances = append(out.Probes.Instances, probe.InstanceState{Instance: v.ID, Generation: v.Generation, Session: 1, StartedAt: v.ObservedAt, SessionStartedAt: v.ObservedAt, Conditions: conds})
		eligible := v.Running && v.Startup && v.Ready && v.Live
		reason := qualification.ReasonEligible
		if !eligible {
			reason = qualification.ReasonReadinessFailed
		}
		out.Qualification.Decisions = append(out.Qualification.Decisions, qualification.Decision{Instance: v.ID, Generation: v.Generation, Revision: revision, Eligible: eligible, Reason: reason, EvaluatedAt: v.ObservedAt, ProbeSequence: 1, EventOrdinal: li.LastEventOrdinal})
		revision++
	}
	for _, v := range old.Endpoints {
		ep := publisher.Endpoint{ID: v.Service + "/" + v.Instance, Service: v.Service, Instance: v.Instance, Address: v.Address, Generation: v.Generation, Published: v.Published, Revision: out.Publication.Next, DecisionRevision: out.Publication.Next, Reason: "migrated-v1"}
		if v.Published {
			ep.PublishedAt = old.SavedAt
		} else {
			ep.WithdrawnAt = old.SavedAt
		}
		out.Publication.Next++
		out.Publication.Endpoints = append(out.Publication.Endpoints, ep)
		out.Publication.Changes = append(out.Publication.Changes, publisher.Change{Revision: ep.Revision, Endpoint: ep, At: old.SavedAt})
	}
	out.Lifecycle.Next = ordinal
	out.Qualification.Next = revision
	return out, nil
}
func btoi(v bool) int {
	if v {
		return 1
	}
	return 0
}
func WriteLegacyV1(w io.Writer, s LegacyV1) error {
	s.Version = 1
	if s.SavedAt.IsZero() {
		return errors.New("legacy saved_at required")
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(s)
}
