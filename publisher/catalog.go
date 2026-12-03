package publisher

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"pulsebridge/lifecycle"
	"pulsebridge/qualification"
)

// DefaultMinHealthy preserves the historical single-instance behaviour. A
// service only publishes endpoints while at least this many of its current
// instances are eligible.
const DefaultMinHealthy = 1

// ReasonServiceThreshold is recorded on endpoints that are individually
// eligible but withheld because the service as a whole has too few healthy
// instances. The endpoint stays known to the catalog (and keeps its eligibility)
// so it can be published again without waiting for another probe observation.
const ReasonServiceThreshold = "insufficient_healthy_instances"

type Endpoint struct {
	ID               string    `json:"id"`
	Service          string    `json:"service"`
	Address          string    `json:"address"`
	Instance         string    `json:"instance"`
	Generation       uint64    `json:"generation"`
	Eligible         bool      `json:"eligible"`
	Published        bool      `json:"published"`
	Revision         uint64    `json:"revision"`
	DecisionRevision uint64    `json:"decision_revision"`
	DecisionReason   string    `json:"decision_reason,omitempty"`
	PublishedAt      time.Time `json:"published_at,omitempty"`
	WithdrawnAt      time.Time `json:"withdrawn_at,omitempty"`
	Reason           string    `json:"reason"`
}

type Change struct {
	Revision uint64    `json:"revision"`
	Endpoint Endpoint  `json:"endpoint"`
	At       time.Time `json:"at"`
}

// Evaluation is one instance's current qualification result. A batch always
// carries the current generation of every instance of a service; older
// generations of the same instance are ignored rather than counted twice.
type Evaluation struct {
	Instance lifecycle.Instance
	Decision qualification.Decision
}

type ServicePolicy struct {
	Service    string `json:"service"`
	MinHealthy int    `json:"min_healthy"`
}

type ServiceStatus struct {
	Service        string `json:"service"`
	MinHealthy     int    `json:"min_healthy"`
	Healthy        int    `json:"healthy"`
	Published      int    `json:"published"`
	BelowThreshold bool   `json:"below_threshold"`
}

type Catalog struct {
	mu        sync.RWMutex
	endpoints map[string]Endpoint
	policies  map[string]int
	changes   []Change
	next      uint64
}

func NewCatalog() *Catalog {
	return &Catalog{endpoints: map[string]Endpoint{}, policies: map[string]int{}, next: 1}
}
func endpointID(i lifecycle.Instance) string { return i.Service + "/" + i.ID }

func (c *Catalog) SetServicePolicy(service string, minHealthy int) error {
	if service == "" {
		return fmt.Errorf("service policy: service is required")
	}
	if minHealthy < 1 {
		return fmt.Errorf("service policy: min healthy must be positive")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.policies[service] = minHealthy
	return nil
}

func (c *Catalog) ServicePolicy(service string) (int, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	n, ok := c.policies[service]
	return n, ok
}

func (c *Catalog) minHealthyLocked(service string) int {
	if n, ok := c.policies[service]; ok && n > 0 {
		return n
	}
	return DefaultMinHealthy
}

// Apply reconciles one instance and then re-evaluates the publication gate for
// its service from the catalog's stored eligibility. Callers that can provide
// every current instance of the service should use ApplyBatch so that all
// endpoints are published or withdrawn in one atomic step.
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
	old, existed := c.endpoints[id]
	if _, err := c.applyLocked(i.Service, at, []Evaluation{{Instance: i, Decision: d}}, false); err != nil {
		return Endpoint{}, false, err
	}
	current := c.endpoints[id]
	changed := !existed || current.Revision != old.Revision
	return current, changed, nil
}

// ApplyBatch atomically reconciles all current instances of a service. The
// healthy count is computed once, after duplicate/old generations are
// collapsed, so a batch that swaps old instances for new ones cannot transiently
// cross the threshold. Every eligible endpoint is published together, and every
// endpoint is withheld together when the service falls below the threshold.
func (c *Catalog) ApplyBatch(service string, at time.Time, entries []Evaluation) ([]Change, error) {
	if service == "" {
		return nil, fmt.Errorf("publication service required")
	}
	if at.IsZero() {
		return nil, fmt.Errorf("publication timestamp required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applyLocked(service, at, entries, true)
}

func (c *Catalog) applyLocked(service string, at time.Time, entries []Evaluation, full bool) ([]Change, error) {
	// Keep exactly one evaluation per instance ID. The highest generation is
	// the current one; an older entry in the same batch is discarded rather
	// than counted as another healthy instance.
	normalized := map[string]Evaluation{}
	for _, ev := range entries {
		i, d := ev.Instance, ev.Decision
		if i.Service != service {
			return nil, fmt.Errorf("evaluation for service %q supplied to service %q", i.Service, service)
		}
		if i.ID == "" || i.Generation == 0 {
			return nil, fmt.Errorf("evaluation lacks instance identity")
		}
		if d.Instance != i.ID || d.Generation != i.Generation {
			return nil, fmt.Errorf("decision does not own instance generation")
		}
		prior, ok := normalized[i.ID]
		if !ok || i.Generation > prior.Instance.Generation ||
			(i.Generation == prior.Instance.Generation && d.Revision > prior.Decision.Revision) {
			normalized[i.ID] = ev
		}
	}

	old := map[string]Endpoint{}
	for id, ep := range c.endpoints {
		if ep.Service == service {
			old[id] = ep
		}
	}

	pending := map[string]Endpoint{}
	for id, ep := range old {
		pending[id] = ep
	}
	for id, ev := range normalized {
		i, d := ev.Instance, ev.Decision
		id = endpointID(i)
		if prev, ok := old[id]; ok && prev.Generation > i.Generation {
			return nil, fmt.Errorf("stale generation cannot replace endpoint")
		}
		pending[id] = Endpoint{
			ID:               id,
			Service:          service,
			Address:          i.Address,
			Instance:         i.ID,
			Generation:       i.Generation,
			Eligible:         d.Eligible,
			DecisionRevision: d.Revision,
			DecisionReason:   string(d.Reason),
			Reason:           string(d.Reason),
		}
	}
	if full {
		// A full reconciliation knows every current instance of the service.
		// Endpoints for instances no longer present must not count towards the
		// healthy total.
		for id, ep := range pending {
			if _, ok := normalized[ep.Instance]; !ok {
				ep.Eligible = false
				ep.DecisionReason = "instance_missing"
				ep.Reason = "instance_missing"
				pending[id] = ep
			}
		}
	}

	healthy := 0
	for _, ep := range pending {
		if ep.Eligible {
			healthy++
		}
	}
	gate := healthy >= c.minHealthyLocked(service)

	var changes []Change
	for id, ep := range pending {
		published := ep.Eligible && gate
		reason := ep.DecisionReason
		if !ep.Eligible && reason == "" {
			reason = ep.Reason
		}
		if ep.Eligible && !gate {
			reason = ReasonServiceThreshold
		}
		ep.Published = published
		ep.Reason = reason

		prev, existed := old[id]
		changed := !existed ||
			prev.Generation != ep.Generation ||
			prev.Address != ep.Address ||
			prev.Eligible != ep.Eligible ||
			prev.Published != ep.Published ||
			prev.DecisionRevision != ep.DecisionRevision ||
			prev.DecisionReason != ep.DecisionReason ||
			prev.Reason != ep.Reason
		if !changed {
			pending[id] = prev
			continue
		}
		ep.Revision = c.next
		c.next++
		if published {
			ep.PublishedAt = at
		} else {
			ep.WithdrawnAt = at
		}
		pending[id] = ep
		changes = append(changes, Change{Revision: ep.Revision, Endpoint: ep, At: at})
	}

	for id, ep := range pending {
		c.endpoints[id] = ep
	}
	sort.Slice(changes, func(i, j int) bool { return changes[i].Revision < changes[j].Revision })
	return changes, nil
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
		ep.Eligible = false
		ep.DecisionReason = reason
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

func (c *Catalog) ServiceStatus(service string) ServiceStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()
	st := ServiceStatus{Service: service, MinHealthy: c.minHealthyLocked(service)}
	for _, ep := range c.endpoints {
		if ep.Service != service {
			continue
		}
		if ep.Eligible {
			st.Healthy++
		}
		if ep.Published {
			st.Published++
		}
	}
	st.BelowThreshold = st.Healthy < st.MinHealthy
	return st
}

func (c *Catalog) ServiceStatuses() []ServiceStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()
	seen := map[string]bool{}
	for service := range c.policies {
		seen[service] = true
	}
	for _, ep := range c.endpoints {
		seen[ep.Service] = true
	}
	out := make([]ServiceStatus, 0, len(seen))
	for service := range seen {
		st := ServiceStatus{Service: service, MinHealthy: c.minHealthyLocked(service)}
		for _, ep := range c.endpoints {
			if ep.Service != service {
				continue
			}
			if ep.Eligible {
				st.Healthy++
			}
			if ep.Published {
				st.Published++
			}
		}
		st.BelowThreshold = st.Healthy < st.MinHealthy
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Service < out[j].Service })
	return out
}

type State struct {
	Endpoints []Endpoint      `json:"endpoints"`
	Changes   []Change        `json:"changes"`
	Policies  []ServicePolicy `json:"policies,omitempty"`
	Next      uint64          `json:"next"`
}

func (c *Catalog) Export() State {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s := State{Changes: append([]Change(nil), c.changes...), Next: c.next}
	for _, e := range c.endpoints {
		s.Endpoints = append(s.Endpoints, e)
	}
	sort.Slice(s.Endpoints, func(i, j int) bool { return s.Endpoints[i].ID < s.Endpoints[j].ID })
	for service, n := range c.policies {
		s.Policies = append(s.Policies, ServicePolicy{Service: service, MinHealthy: n})
	}
	sort.Slice(s.Policies, func(i, j int) bool { return s.Policies[i].Service < s.Policies[j].Service })
	return s
}
func (c *Catalog) Restore(s State) error {
	m := map[string]Endpoint{}
	var max uint64
	for _, e := range s.Endpoints {
		if e.ID == "" || e.Generation == 0 {
			return fmt.Errorf("invalid endpoint")
		}
		// v2 checkpoints written before service thresholds did not persist
		// eligibility separately. A published endpoint was necessarily eligible.
		if e.Published && !e.Eligible {
			e.Eligible = true
		}
		if e.DecisionReason == "" {
			e.DecisionReason = e.Reason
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
	policies := map[string]int{}
	for _, p := range s.Policies {
		if p.Service == "" || p.MinHealthy < 1 {
			return fmt.Errorf("invalid service policy")
		}
		policies[p.Service] = p.MinHealthy
	}
	if s.Next <= max {
		s.Next = max + 1
	}
	if s.Next == 0 {
		s.Next = 1
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endpoints = m
	c.policies = policies
	c.changes = append([]Change(nil), s.Changes...)
	c.next = s.Next
	return nil
}
