package publisher

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"pulsebridge/lifecycle"
	"pulsebridge/qualification"
)

type Endpoint struct {
	ID               string    `json:"id"`
	Service          string    `json:"service"`
	Address          string    `json:"address"`
	Instance         string    `json:"instance"`
	Generation       uint64    `json:"generation"`
	Published        bool      `json:"published"`
	Revision         uint64    `json:"revision"`
	DecisionRevision uint64    `json:"decision_revision"`
	PublishedAt      time.Time `json:"published_at,omitempty"`
	WithdrawnAt      time.Time `json:"withdrawn_at,omitempty"`
	Reason           string    `json:"reason"`
}

type Change struct {
	Revision uint64    `json:"revision"`
	Endpoint Endpoint  `json:"endpoint"`
	At       time.Time `json:"at"`
}
type Catalog struct {
	mu        sync.RWMutex
	endpoints map[string]Endpoint
	changes   []Change
	next      uint64
	// floor is the compaction lower bound: every change with
	// Revision <= floor has been removed from changes, while its effect is
	// already materialized in endpoints. floor is monotonic and is persisted
	// so a restart never moves it backwards.
	floor uint64
}

func NewCatalog() *Catalog                   { return &Catalog{endpoints: map[string]Endpoint{}, next: 1} }
func endpointID(i lifecycle.Instance) string { return i.Service + "/" + i.ID }

func (c *Catalog) Apply(i lifecycle.Instance, d qualification.Decision, at time.Time) (Endpoint, bool, error) {
	if i.ID != d.Instance || i.Generation != d.Generation {
		return Endpoint{}, false, fmt.Errorf("decision does not own instance generation")
	}
	if at.IsZero() {
		return Endpoint{}, false, fmt.Errorf("publication timestamp required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	id := endpointID(i)
	old, ok := c.endpoints[id]
	if ok && old.Generation > i.Generation {
		return Endpoint{}, false, fmt.Errorf("stale generation cannot replace endpoint")
	}
	newValue := Endpoint{ID: id, Service: i.Service, Address: i.Address, Instance: i.ID, Generation: i.Generation, Published: d.Eligible, DecisionRevision: d.Revision, Reason: string(d.Reason)}
	if ok && old.Generation == newValue.Generation && old.Published == newValue.Published && old.Address == newValue.Address && old.DecisionRevision == newValue.DecisionRevision {
		return old, false, nil
	}
	newValue.Revision = c.next
	c.next++
	if d.Eligible {
		newValue.PublishedAt = at
	} else {
		newValue.WithdrawnAt = at
	}
	c.endpoints[id] = newValue
	c.changes = append(c.changes, Change{Revision: newValue.Revision, Endpoint: newValue, At: at})
	return newValue, true, nil
}

func (c *Catalog) WithdrawInstance(instance string, generation uint64, reason string, at time.Time) (Endpoint, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, ep := range c.endpoints {
		if ep.Instance != instance {
			continue
		}
		if ep.Generation != generation {
			return Endpoint{}, false, fmt.Errorf("stale generation cannot withdraw endpoint")
		}
		if !ep.Published {
			return ep, false, nil
		}
		ep.Published = false
		ep.Reason = reason
		ep.WithdrawnAt = at
		ep.Revision = c.next
		c.next++
		c.endpoints[id] = ep
		c.changes = append(c.changes, Change{Revision: ep.Revision, Endpoint: ep, At: at})
		return ep, true, nil
	}
	return Endpoint{}, false, nil
}

func (c *Catalog) Published(service string) []Endpoint {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []Endpoint
	for _, e := range c.endpoints {
		if e.Published && (service == "" || e.Service == service) {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
func (c *Catalog) All() []Endpoint {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]Endpoint, 0, len(c.endpoints))
	for _, e := range c.endpoints {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
func (c *Catalog) Changes(after uint64) []Change {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []Change
	for _, e := range c.changes {
		if e.Revision > after {
			out = append(out, e)
		}
	}
	return out
}

type State struct {
	Endpoints []Endpoint `json:"endpoints"`
	Changes   []Change   `json:"changes"`
	Next      uint64     `json:"next"`
	// Floor is the persisted compaction lower bound. Revisions at or below
	// Floor are no longer present in Changes; the Endpoints slice already
	// reflects their effect. Zero means nothing has been compacted.
	Floor uint64 `json:"floor"`
}

func (c *Catalog) Export() State {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s := State{Changes: append([]Change(nil), c.changes...), Next: c.next, Floor: c.floor}
	for _, e := range c.endpoints {
		s.Endpoints = append(s.Endpoints, e)
	}
	return s
}
func (c *Catalog) Restore(s State) error {
	m := map[string]Endpoint{}
	var max uint64
	for _, e := range s.Endpoints {
		if e.ID == "" || e.Generation == 0 {
			return fmt.Errorf("invalid endpoint")
		}
		m[e.ID] = e
		if e.Revision > max {
			max = e.Revision
		}
	}
	for _, ch := range s.Changes {
		if ch.Revision > max {
			max = ch.Revision
		}
	}
	if s.Next <= max {
		s.Next = max + 1
	}
	if s.Next == 0 {
		s.Next = 1
	}
	// The floor can never exceed the highest revision ever assigned: the
	// revision at the compaction point is always represented either by a
	// retained change or by the endpoint state it produced.
	if s.Floor > max {
		return fmt.Errorf("compaction floor %d exceeds latest revision %d", s.Floor, max)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endpoints = m
	c.changes = append([]Change(nil), s.Changes...)
	c.next = s.Next
	// A restored checkpoint is the authoritative persisted lineage, but the
	// floor is a lower bound by definition: never let it decrease against a
	// catalog that already carries a newer one (e.g. repeated Restore).
	if s.Floor > c.floor {
		c.floor = s.Floor
	}
	return nil
}
