package qualification

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"pulsebridge/lifecycle"
	"pulsebridge/probe"
)

type Reason string

const (
	ReasonEligible         Reason = "eligible"
	ReasonNotRunning       Reason = "not_running"
	ReasonStartupPending   Reason = "startup_pending"
	ReasonReadinessFailed  Reason = "readiness_failed"
	ReasonLivenessFailed   Reason = "liveness_failed"
	ReasonObservationStale Reason = "observation_stale"
	ReasonTerminating      Reason = "terminating"
	ReasonStopped          Reason = "stopped"
)

type Decision struct {
	Instance      string    `json:"instance"`
	Generation    uint64    `json:"generation"`
	Revision      uint64    `json:"revision"`
	Eligible      bool      `json:"eligible"`
	Reason        Reason    `json:"reason"`
	EvaluatedAt   time.Time `json:"evaluated_at"`
	ProbeSequence uint64    `json:"probe_sequence"`
	EventOrdinal  uint64    `json:"event_ordinal"`
	// StartupChecks is the per-named-sub-check runtime view that produced
	// the startup gate. It is empty when the legacy single startup gate is
	// in use.
	StartupChecks map[string]probe.StartupCheckState `json:"startup_checks,omitempty"`
}

type Policy struct {
	MaxObservationAge time.Duration `json:"max_observation_age"`
	RequireLiveness   bool          `json:"require_liveness"`
}

type Engine struct {
	mu        sync.RWMutex
	policy    Policy
	decisions map[string]Decision
	next      uint64
}

func New(policy Policy) *Engine {
	if policy.MaxObservationAge <= 0 {
		policy.MaxObservationAge = 10 * time.Second
	}
	return &Engine{policy: policy, decisions: map[string]Decision{}, next: 1}
}

func (e *Engine) Evaluate(inst lifecycle.Instance, ps probe.InstanceState, now time.Time) (Decision, error) {
	if now.IsZero() {
		return Decision{}, fmt.Errorf("evaluation time is required")
	}
	if inst.ID != ps.Instance || inst.Generation != ps.Generation {
		return Decision{}, fmt.Errorf("lifecycle and probe identities differ")
	}
	d := Decision{Instance: inst.ID, Generation: inst.Generation, EvaluatedAt: now, EventOrdinal: inst.LastEventOrdinal, Reason: ReasonEligible, Eligible: true}
	if len(ps.StartupChecks) > 0 {
		d.StartupChecks = make(map[string]probe.StartupCheckState, len(ps.StartupChecks))
		for name, sc := range ps.StartupChecks {
			d.StartupChecks[name] = sc
		}
	}
	startup := ps.Conditions[probe.Startup]
	ready := ps.Conditions[probe.Readiness]
	live := ps.Conditions[probe.Liveness]
	d.ProbeSequence = max(startup.LastSequence, max(ready.LastSequence, live.LastSequence))
	switch inst.Phase {
	case lifecycle.PhasePending:
		d.Eligible = false
		d.Reason = ReasonNotRunning
	case lifecycle.PhaseTerminating:
		d.Eligible = false
		d.Reason = ReasonTerminating
	case lifecycle.PhaseStopped:
		d.Eligible = false
		d.Reason = ReasonStopped
	case lifecycle.PhaseRunning:
		if !startup.Healthy {
			d.Eligible = false
			d.Reason = ReasonStartupPending
		} else if !ready.Healthy {
			d.Eligible = false
			d.Reason = ReasonReadinessFailed
		} else if e.policy.RequireLiveness && !live.Healthy {
			d.Eligible = false
			d.Reason = ReasonLivenessFailed
		} else if now.Sub(ready.LastObservation) > e.policy.MaxObservationAge {
			d.Eligible = false
			d.Reason = ReasonObservationStale
		}
	default:
		d.Eligible = false
		d.Reason = ReasonNotRunning
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	prior, ok := e.decisions[inst.ID]
	if ok && prior.Generation > inst.Generation {
		return Decision{}, fmt.Errorf("refusing stale qualification generation")
	}
	d.Revision = e.next
	e.next++
	e.decisions[inst.ID] = d
	return d, nil
}

func (e *Engine) Get(id string) (Decision, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	d, ok := e.decisions[id]
	return d, ok
}
func (e *Engine) List() []Decision {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]Decision, 0, len(e.decisions))
	for _, d := range e.decisions {
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Instance < out[j].Instance })
	return out
}

type State struct {
	Policy    Policy     `json:"policy"`
	Decisions []Decision `json:"decisions"`
	Next      uint64     `json:"next"`
}

func (e *Engine) Export() State {
	e.mu.RLock()
	defer e.mu.RUnlock()
	s := State{Policy: e.policy, Next: e.next}
	for _, d := range e.decisions {
		s.Decisions = append(s.Decisions, d)
	}
	return s
}
func (e *Engine) Restore(s State) error {
	if s.Policy.MaxObservationAge <= 0 {
		return fmt.Errorf("invalid qualification policy")
	}
	m := map[string]Decision{}
	var maxRev uint64
	for _, d := range s.Decisions {
		if d.Instance == "" || d.Generation == 0 {
			return fmt.Errorf("invalid restored decision")
		}
		m[d.Instance] = d
		if d.Revision > maxRev {
			maxRev = d.Revision
		}
	}
	if s.Next <= maxRev {
		s.Next = maxRev + 1
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.policy = s.Policy
	e.decisions = m
	e.next = s.Next
	return nil
}
func max(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
