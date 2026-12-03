package probe

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

var (
	ErrUnknownKind = errors.New("unknown probe kind")
	ErrStale       = errors.New("stale probe observation")
	ErrOutOfOrder  = errors.New("out-of-order probe observation")
)

type Evaluator struct {
	mu       sync.RWMutex
	policies map[Kind]Policy
	states   map[string]InstanceState
}

func NewEvaluator(policies map[Kind]Policy) (*Evaluator, error) {
	copyPolicies := map[Kind]Policy{}
	for _, k := range []Kind{Startup, Readiness, Liveness} {
		p, ok := policies[k]
		if !ok {
			return nil, fmt.Errorf("missing %s policy", k)
		}
		if err := validatePolicy(p); err != nil {
			return nil, fmt.Errorf("%s: %w", k, err)
		}
		copyPolicies[k] = p
	}
	return &Evaluator{policies: copyPolicies, states: map[string]InstanceState{}}, nil
}

func validatePolicy(p Policy) error {
	if p.Period <= 0 || p.Timeout <= 0 || p.SuccessThreshold <= 0 || p.FailureThreshold <= 0 {
		return errors.New("period, timeout and thresholds must be positive")
	}
	return nil
}

func (e *Evaluator) Register(instance string, generation uint64, started time.Time) error {
	if instance == "" || generation == 0 || started.IsZero() {
		return errors.New("instance, generation and start time are required")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	prior, ok := e.states[instance]
	if ok && generation <= prior.Generation {
		return fmt.Errorf("%w: current=%d", ErrStale, prior.Generation)
	}
	e.states[instance] = InstanceState{Instance: instance, Generation: generation, StartedAt: started, Conditions: map[Kind]Condition{Startup: {}, Readiness: {}, Liveness: {}}}
	return nil
}

func (e *Evaluator) Observe(o Observation) (InstanceState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	st, ok := e.states[o.Instance]
	if !ok {
		return InstanceState{}, fmt.Errorf("probe instance not registered")
	}
	next, err := applyObservation(st, o, e.policies)
	if err != nil {
		return InstanceState{}, err
	}
	e.states[o.Instance] = next
	return cloneState(next), nil
}

// PreviewGroup applies obs in request order to a transient copy of the
// instance state without modifying the evaluator. It returns the resulting
// state and the index (within obs) of the first observation that rejected the
// group; failedIndex is -1 when every observation applied. A group is
// validated as a unit: a rejection leaves the evaluator untouched and the
// caller must not commit the returned state.
func (e *Evaluator) PreviewGroup(instance string, obs []Observation) (InstanceState, int, error) {
	if len(obs) == 0 {
		return InstanceState{}, -1, errors.New("empty observation group")
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	st, ok := e.states[instance]
	if !ok {
		return InstanceState{}, 0, fmt.Errorf("probe instance not registered")
	}
	cur := cloneState(st)
	for i, o := range obs {
		next, err := applyObservation(cur, o, e.policies)
		if err != nil {
			return InstanceState{}, i, err
		}
		cur = next
	}
	return cur, -1, nil
}

// CommitState publishes a state previously produced by PreviewGroup.
func (e *Evaluator) CommitState(s InstanceState) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.states[s.Instance] = cloneState(s)
}

// applyObservation validates o against st and returns the advanced state. The
// input state and its condition map are never mutated; the returned state owns
// a private copy of the conditions map. The semantics mirror Observe exactly.
func applyObservation(st InstanceState, o Observation, policies map[Kind]Policy) (InstanceState, error) {
	if st.Generation != o.Generation {
		return InstanceState{}, fmt.Errorf("%w: current=%d supplied=%d", ErrStale, st.Generation, o.Generation)
	}
	p, ok := policies[o.Kind]
	if !ok {
		return InstanceState{}, ErrUnknownKind
	}
	c := st.Conditions[o.Kind]
	if o.Sequence <= c.LastSequence {
		return InstanceState{}, fmt.Errorf("%w: current=%d supplied=%d", ErrOutOfOrder, c.LastSequence, o.Sequence)
	}
	if o.StartedAt.Before(st.StartedAt) {
		return InstanceState{}, fmt.Errorf("%w: observation precedes generation", ErrStale)
	}
	if o.FinishedAt.Before(o.StartedAt) {
		return InstanceState{}, errors.New("probe completion precedes start")
	}
	if o.Latency == 0 {
		o.Latency = o.FinishedAt.Sub(o.StartedAt)
	}
	effective := o.Success && o.Latency <= p.Timeout
	if o.Kind != Startup {
		startup := st.Conditions[Startup]
		if !startup.Healthy {
			effective = false
			if o.Detail == "" {
				o.Detail = "startup gate is not healthy"
			}
		}
	}
	was := c.Healthy
	c.Known = true
	c.LastSequence = o.Sequence
	c.LastObservation = o.FinishedAt
	c.LastDetail = o.Detail
	if effective {
		c.ConsecutiveSuccess++
		c.ConsecutiveFailure = 0
		if c.ConsecutiveSuccess >= p.SuccessThreshold {
			c.Healthy = true
		}
	} else {
		c.ConsecutiveFailure++
		c.ConsecutiveSuccess = 0
		if c.ConsecutiveFailure >= p.FailureThreshold {
			c.Healthy = false
		}
	}
	if was != c.Healthy || c.LastTransition.IsZero() {
		c.LastTransition = o.FinishedAt
	}
	next := cloneState(st)
	next.Conditions[o.Kind] = c
	return next, nil
}

func (e *Evaluator) State(id string) (InstanceState, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	s, ok := e.states[id]
	return cloneState(s), ok
}
func (e *Evaluator) Remove(id string, generation uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	s, ok := e.states[id]
	if !ok {
		return nil
	}
	if s.Generation != generation {
		return ErrStale
	}
	delete(e.states, id)
	return nil
}
func (e *Evaluator) List() []InstanceState {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]InstanceState, 0, len(e.states))
	for _, s := range e.states {
		out = append(out, cloneState(s))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Instance < out[j].Instance })
	return out
}
func cloneState(s InstanceState) InstanceState {
	m := map[Kind]Condition{}
	for k, v := range s.Conditions {
		m[k] = v
	}
	s.Conditions = m
	return s
}

type State struct {
	Policies  map[Kind]Policy `json:"policies"`
	Instances []InstanceState `json:"instances"`
}

func (e *Evaluator) Export() State {
	e.mu.RLock()
	defer e.mu.RUnlock()
	s := State{Policies: map[Kind]Policy{}}
	for k, v := range e.policies {
		s.Policies[k] = v
	}
	for _, v := range e.states {
		s.Instances = append(s.Instances, cloneState(v))
	}
	sort.Slice(s.Instances, func(i, j int) bool { return s.Instances[i].Instance < s.Instances[j].Instance })
	return s
}
func (e *Evaluator) Restore(s State) error {
	n, err := NewEvaluator(s.Policies)
	if err != nil {
		return err
	}
	for _, v := range s.Instances {
		if v.Instance == "" || v.Generation == 0 {
			return errors.New("invalid restored probe instance")
		}
		n.states[v.Instance] = cloneState(v)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.policies = n.policies
	e.states = n.states
	return nil
}
