package lifecycle

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

type Phase string

const (
	PhasePending     Phase = "pending"
	PhaseRunning     Phase = "running"
	PhaseTerminating Phase = "terminating"
	PhaseStopped     Phase = "stopped"
)

type Instance struct {
	ID               string    `json:"id"`
	Service          string    `json:"service"`
	Address          string    `json:"address"`
	Generation       uint64    `json:"generation"`
	Phase            Phase     `json:"phase"`
	CreatedAt        time.Time `json:"created_at"`
	StartedAt        time.Time `json:"started_at,omitempty"`
	TerminationAt    time.Time `json:"termination_at,omitempty"`
	GraceDeadline    time.Time `json:"grace_deadline,omitempty"`
	StoppedAt        time.Time `json:"stopped_at,omitempty"`
	LastEventOrdinal uint64    `json:"last_event_ordinal"`
}

type EventKind string

const (
	EventCreated              EventKind = "created"
	EventStarted              EventKind = "started"
	EventTerminationBegun     EventKind = "termination_begun"
	EventTerminationCancelled EventKind = "termination_cancelled"
	EventStopped              EventKind = "stopped"
)

// EventDrainCancelled is an alias for EventTerminationCancelled for callers
// that phrase the operation as revoking the drain.
const EventDrainCancelled EventKind = EventTerminationCancelled

type Event struct {
	Ordinal    uint64    `json:"ordinal"`
	Kind       EventKind `json:"kind"`
	Instance   string    `json:"instance"`
	Generation uint64    `json:"generation"`
	At         time.Time `json:"at"`
	Deadline   time.Time `json:"deadline,omitempty"`
}

var (
	ErrNotFound           = errors.New("instance not found")
	ErrStaleGeneration    = errors.New("stale instance generation")
	ErrInvalidPhase       = errors.New("invalid lifecycle phase transition")
	ErrTerminationExpired = errors.New("termination grace deadline already reached")
)

type Registry struct {
	mu        sync.RWMutex
	instances map[string]Instance
	events    []Event
	next      uint64
}

func NewRegistry() *Registry {
	return &Registry{instances: make(map[string]Instance), next: 1}
}

func (r *Registry) Create(id, service, address string, generation uint64, at time.Time) (Instance, error) {
	if id == "" || service == "" || address == "" || generation == 0 || at.IsZero() {
		return Instance{}, fmt.Errorf("create instance: id, service, address, generation and timestamp are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if prior, ok := r.instances[id]; ok && generation <= prior.Generation {
		return Instance{}, fmt.Errorf("%w: current=%d supplied=%d", ErrStaleGeneration, prior.Generation, generation)
	}
	item := Instance{ID: id, Service: service, Address: address, Generation: generation, Phase: PhasePending, CreatedAt: at}
	r.appendLocked(&item, EventCreated, at, time.Time{})
	r.instances[id] = item
	return item, nil
}

func (r *Registry) Start(id string, generation uint64, at time.Time) (Instance, error) {
	return r.transition(id, generation, at, EventStarted, func(item *Instance) error {
		if item.Phase != PhasePending {
			return ErrInvalidPhase
		}
		item.Phase, item.StartedAt = PhaseRunning, at
		return nil
	})
}

func (r *Registry) BeginTermination(id string, generation uint64, at time.Time, grace time.Duration) (Instance, error) {
	if grace < 0 {
		return Instance{}, fmt.Errorf("grace duration must be non-negative")
	}
	return r.transitionDeadline(id, generation, at, at.Add(grace), EventTerminationBegun, func(item *Instance) error {
		if item.Phase != PhaseRunning {
			return ErrInvalidPhase
		}
		item.Phase, item.TerminationAt, item.GraceDeadline = PhaseTerminating, at, at.Add(grace)
		return nil
	})
}

func (r *Registry) Stop(id string, generation uint64, at time.Time) (Instance, error) {
	return r.transition(id, generation, at, EventStopped, func(item *Instance) error {
		if item.Phase != PhaseRunning && item.Phase != PhaseTerminating {
			return ErrInvalidPhase
		}
		item.Phase, item.StoppedAt = PhaseStopped, at
		return nil
	})
}

// CancelTermination revokes an in-progress termination so the instance
// returns to the running phase. Recovery is only accepted while the instance
// is still Terminating (the container is alive and has not been stopped) and
// the supplied timestamp is strictly before the grace deadline. A deadline
// that has elapsed, or an instance that is already Stopped, can never be
// revived by this operation.
func (r *Registry) CancelTermination(id string, generation uint64, at time.Time) (Instance, error) {
	return r.transition(id, generation, at, EventTerminationCancelled, func(item *Instance) error {
		if item.Phase != PhaseTerminating {
			return fmt.Errorf("%w: phase is %s", ErrInvalidPhase, item.Phase)
		}
		if at.Before(item.TerminationAt) {
			return errors.New("cancel timestamp precedes termination begin")
		}
		if !at.Before(item.GraceDeadline) {
			return fmt.Errorf("%w: grace_deadline=%s at=%s", ErrTerminationExpired, item.GraceDeadline.Format(time.RFC3339Nano), at.Format(time.RFC3339Nano))
		}
		item.Phase = PhaseRunning
		item.TerminationAt = time.Time{}
		item.GraceDeadline = time.Time{}
		return nil
	})
}

// CancelTerminate is an alias for CancelTermination, matching the naming used
// by the application layer and the HTTP action.
func (r *Registry) CancelTerminate(id string, generation uint64, at time.Time) (Instance, error) {
	return r.CancelTermination(id, generation, at)
}

func (r *Registry) transition(id string, generation uint64, at time.Time, kind EventKind, fn func(*Instance) error) (Instance, error) {
	return r.transitionDeadline(id, generation, at, time.Time{}, kind, fn)
}

func (r *Registry) transitionDeadline(id string, generation uint64, at, deadline time.Time, kind EventKind, fn func(*Instance) error) (Instance, error) {
	if at.IsZero() {
		return Instance{}, fmt.Errorf("transition timestamp is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	item, ok := r.instances[id]
	if !ok {
		return Instance{}, ErrNotFound
	}
	if item.Generation != generation {
		return Instance{}, fmt.Errorf("%w: current=%d supplied=%d", ErrStaleGeneration, item.Generation, generation)
	}
	if at.Before(item.CreatedAt) {
		return Instance{}, fmt.Errorf("event timestamp precedes creation")
	}
	if err := fn(&item); err != nil {
		return Instance{}, fmt.Errorf("%w: %s -> %s", err, item.Phase, kind)
	}
	r.appendLocked(&item, kind, at, deadline)
	r.instances[id] = item
	return item, nil
}

func (r *Registry) appendLocked(item *Instance, kind EventKind, at, deadline time.Time) {
	e := Event{Ordinal: r.next, Kind: kind, Instance: item.ID, Generation: item.Generation, At: at, Deadline: deadline}
	r.next++
	item.LastEventOrdinal = e.Ordinal
	r.events = append(r.events, e)
}

func (r *Registry) Get(id string) (Instance, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := r.instances[id]
	return v, ok
}

func (r *Registry) List() []Instance {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Instance, 0, len(r.instances))
	for _, v := range r.instances {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (r *Registry) Events(after uint64) []Event {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Event, 0)
	for _, e := range r.events {
		if e.Ordinal > after {
			out = append(out, e)
		}
	}
	return out
}

type State struct {
	Instances []Instance `json:"instances"`
	Events    []Event    `json:"events"`
	Next      uint64     `json:"next"`
}

func (r *Registry) Export() State {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s := State{Events: append([]Event(nil), r.events...), Next: r.next}
	for _, v := range r.instances {
		s.Instances = append(s.Instances, v)
	}
	sort.Slice(s.Instances, func(i, j int) bool { return s.Instances[i].ID < s.Instances[j].ID })
	return s
}

func (r *Registry) Restore(s State) error {
	seen := map[string]Instance{}
	var max uint64
	for _, v := range s.Instances {
		if v.ID == "" || v.Generation == 0 {
			return fmt.Errorf("invalid restored instance")
		}
		seen[v.ID] = v
	}
	for _, e := range s.Events {
		if e.Ordinal <= max {
			return fmt.Errorf("event ordinals are not increasing")
		}
		max = e.Ordinal
	}
	if s.Next <= max {
		s.Next = max + 1
	}
	if s.Next == 0 {
		s.Next = 1
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.instances = seen
	r.events = append([]Event(nil), s.Events...)
	r.next = s.Next
	return nil
}
