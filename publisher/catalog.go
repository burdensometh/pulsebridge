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
	rotation  map[string][]string
	changes   []Change
	next      uint64
}

func NewCatalog() *Catalog {
	return &Catalog{endpoints: map[string]Endpoint{}, rotation: map[string][]string{}, next: 1}
}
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
	c.rotateLocked(old, ok, newValue)
	c.changes = append(c.changes, Change{Revision: newValue.Revision, Endpoint: newValue, At: at})
	return newValue, true, nil
}

// rotateLocked keeps the per-service rotation set equal to the set of
// published endpoints. It runs inside the catalog lock together with the
// endpoint write, so the rotation set can never drift from the published
// set and Pick never has to copy, filter or sort at selection time.
func (c *Catalog) rotateLocked(old Endpoint, hadOld bool, new Endpoint) {
	was := hadOld && old.Published
	if was && (!new.Published || old.Service != new.Service) {
		c.rotation[old.Service] = removeSorted(c.rotation[old.Service], old.ID)
		if len(c.rotation[old.Service]) == 0 {
			delete(c.rotation, old.Service)
		}
	}
	if new.Published && (!was || old.Service != new.Service) {
		c.rotation[new.Service] = insertSorted(c.rotation[new.Service], new.ID)
	}
}

func insertSorted(ids []string, id string) []string {
	i := sort.SearchStrings(ids, id)
	if i < len(ids) && ids[i] == id {
		return ids
	}
	ids = append(ids, "")
	copy(ids[i+1:], ids[i:])
	ids[i] = id
	return ids
}

func removeSorted(ids []string, id string) []string {
	if i := sort.SearchStrings(ids, id); i < len(ids) && ids[i] == id {
		return append(ids[:i], ids[i+1:]...)
	}
	return ids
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
		c.rotation[ep.Service] = removeSorted(c.rotation[ep.Service], ep.ID)
		if len(c.rotation[ep.Service]) == 0 {
			delete(c.rotation, ep.Service)
		}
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

// Pick returns the endpoint at rotation position cursor for a service,
// choosing only among currently published endpoints in ascending endpoint ID
// order, and reports false when the service has no published endpoint. The
// result is identical to indexing Published(service) at cursor%len, but the
// rotation set is maintained on publish and withdraw, so selection copies,
// filters and sorts nothing.
func (c *Catalog) Pick(service string, cursor int) (Endpoint, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ids := c.rotation[service]
	if len(ids) == 0 {
		return Endpoint{}, false
	}
	if cursor < 0 {
		cursor = 0
	}
	return c.endpoints[ids[cursor%len(ids)]], true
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
}

func (c *Catalog) Export() State {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s := State{Changes: append([]Change(nil), c.changes...), Next: c.next}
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
	rotation := map[string][]string{}
	for _, e := range m {
		if e.Published {
			rotation[e.Service] = append(rotation[e.Service], e.ID)
		}
	}
	for _, ids := range rotation {
		sort.Strings(ids)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endpoints = m
	c.rotation = rotation
	c.changes = append([]Change(nil), s.Changes...)
	c.next = s.Next
	return nil
}
