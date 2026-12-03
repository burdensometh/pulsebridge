package traffic

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"pulsebridge/publisher"
)

var (
	ErrNoEndpoint         = errors.New("no published endpoint")
	ErrNoEndpointCapacity = errors.New("no published endpoint with available capacity")
)

type ConnectionState string

const (
	ConnOpen     ConnectionState = "open"
	ConnDraining ConnectionState = "draining"
	ConnClosed   ConnectionState = "closed"
)

type Connection struct {
	ID            string          `json:"id"`
	Service       string          `json:"service"`
	Endpoint      string          `json:"endpoint"`
	Instance      string          `json:"instance"`
	Generation    uint64          `json:"generation"`
	State         ConnectionState `json:"state"`
	OpenedAt      time.Time       `json:"opened_at"`
	DrainDeadline time.Time       `json:"drain_deadline,omitempty"`
	ClosedAt      time.Time       `json:"closed_at,omitempty"`
	CloseReason   string          `json:"close_reason,omitempty"`
	Revision      uint64          `json:"revision"`
}
type Attempt struct {
	ID       uint64    `json:"id"`
	Service  string    `json:"service"`
	At       time.Time `json:"at"`
	Accepted bool      `json:"accepted"`
	Endpoint string    `json:"endpoint,omitempty"`
	Reason   string    `json:"reason"`
}
type Ledger struct {
	mu          sync.RWMutex
	connections map[string]Connection
	attempts    []Attempt
	next        uint64
	cursor      map[string]int
}

func NewLedger() *Ledger {
	return &Ledger{connections: map[string]Connection{}, next: 1, cursor: map[string]int{}}
}

// capKey identifies the slot pool of one instance generation. Slots are
// never stored as a counter: live usage is derived from open and draining
// connections, so a late close from an old generation cannot release slots
// belonging to the generation that replaced it.
type capKey struct {
	Instance   string
	Generation uint64
}

func (l *Ledger) liveCountLocked() map[capKey]int {
	live := map[capKey]int{}
	for _, c := range l.connections {
		if c.State == ConnOpen || c.State == ConnDraining {
			live[capKey{c.Instance, c.Generation}]++
		}
	}
	return live
}

// Capacity reports the slot usage of a set of endpoints. MaxConnections of 0
// means unlimited; Available is -1 for unlimited pools.
type Capacity struct {
	Endpoint       string `json:"endpoint"`
	Service        string `json:"service"`
	Instance       string `json:"instance"`
	Generation     uint64 `json:"generation"`
	MaxConnections int    `json:"max_connections"`
	Live           int    `json:"live_connections"`
	Available      int    `json:"available_connections"`
}

func (l *Ledger) Capacities(endpoints []publisher.Endpoint) []Capacity {
	l.mu.RLock()
	defer l.mu.RUnlock()
	live := l.liveCountLocked()
	out := make([]Capacity, 0, len(endpoints))
	for _, ep := range endpoints {
		used := live[capKey{ep.Instance, ep.Generation}]
		c := Capacity{Endpoint: ep.ID, Service: ep.Service, Instance: ep.Instance, Generation: ep.Generation, MaxConnections: ep.MaxConnections, Live: used, Available: -1}
		if ep.MaxConnections > 0 {
			c.Available = ep.MaxConnections - used
			if c.Available < 0 {
				c.Available = 0
			}
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Endpoint < out[j].Endpoint })
	return out
}

func (l *Ledger) Open(id, service string, at time.Time, endpoints []publisher.Endpoint) (Connection, error) {
	if id == "" || service == "" || at.IsZero() {
		return Connection{}, errors.New("connection id, service and timestamp required")
	}
	sort.Slice(endpoints, func(i, j int) bool { return endpoints[i].ID < endpoints[j].ID })
	l.mu.Lock()
	defer l.mu.Unlock()
	// Idempotent retry: the same connection id always resolves to the
	// connection it already owns. It neither records another attempt nor
	// consumes another slot, even if the original has since closed.
	if existing, ok := l.connections[id]; ok {
		if existing.Service != service {
			err := errors.New("connection id already exists for another service")
			l.attempts = append(l.attempts, Attempt{ID: l.next, Service: service, At: at, Reason: err.Error()})
			l.next++
			return Connection{}, err
		}
		return existing, nil
	}
	attempt := Attempt{ID: l.next, Service: service, At: at}
	l.next++
	valid := make([]publisher.Endpoint, 0)
	for _, e := range endpoints {
		if e.Published && e.Service == service {
			valid = append(valid, e)
		}
	}
	if len(valid) == 0 {
		attempt.Reason = ErrNoEndpoint.Error()
		l.attempts = append(l.attempts, attempt)
		return Connection{}, ErrNoEndpoint
	}
	live := l.liveCountLocked()
	available := make([]publisher.Endpoint, 0, len(valid))
	for _, ep := range valid {
		if ep.MaxConnections > 0 && live[capKey{ep.Instance, ep.Generation}] >= ep.MaxConnections {
			continue
		}
		available = append(available, ep)
	}
	if len(available) == 0 {
		// Full endpoints stay published and visible; only new routing is refused.
		attempt.Reason = ErrNoEndpointCapacity.Error()
		l.attempts = append(l.attempts, attempt)
		return Connection{}, ErrNoEndpointCapacity
	}
	idx := l.cursor[service] % len(available)
	l.cursor[service]++
	ep := available[idx]
	c := Connection{ID: id, Service: service, Endpoint: ep.ID, Instance: ep.Instance, Generation: ep.Generation, State: ConnOpen, OpenedAt: at, Revision: attempt.ID}
	l.connections[id] = c
	attempt.Accepted = true
	attempt.Endpoint = ep.ID
	l.attempts = append(l.attempts, attempt)
	return c, nil
}

func (l *Ledger) BeginDrain(instance string, generation uint64, deadline time.Time) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for id, c := range l.connections {
		if c.Instance == instance && c.Generation == generation && c.State == ConnOpen {
			c.State = ConnDraining
			c.DrainDeadline = deadline
			c.Revision = l.next
			l.next++
			l.connections[id] = c
			n++
		}
	}
	return n
}
func (l *Ledger) Close(id, reason string, at time.Time) (Connection, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	c, ok := l.connections[id]
	if !ok {
		return Connection{}, errors.New("connection not found")
	}
	if c.State == ConnClosed {
		return c, nil
	}
	c.State = ConnClosed
	c.ClosedAt = at
	c.CloseReason = reason
	c.Revision = l.next
	l.next++
	l.connections[id] = c
	return c, nil
}
func (l *Ledger) Expire(now time.Time) []Connection {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Connection
	for id, c := range l.connections {
		if c.State == ConnDraining && !c.DrainDeadline.IsZero() && !now.Before(c.DrainDeadline) {
			c.State = ConnClosed
			c.ClosedAt = now
			c.CloseReason = "termination grace expired"
			c.Revision = l.next
			l.next++
			l.connections[id] = c
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
func (l *Ledger) List() []Connection {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]Connection, 0, len(l.connections))
	for _, c := range l.connections {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
func (l *Ledger) Attempts() []Attempt {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return append([]Attempt(nil), l.attempts...)
}

type State struct {
	Connections []Connection   `json:"connections"`
	Attempts    []Attempt      `json:"attempts"`
	Next        uint64         `json:"next"`
	Cursor      map[string]int `json:"cursor"`
}

func (l *Ledger) Export() State {
	l.mu.RLock()
	defer l.mu.RUnlock()
	s := State{Attempts: append([]Attempt(nil), l.attempts...), Next: l.next, Cursor: map[string]int{}}
	for _, c := range l.connections {
		s.Connections = append(s.Connections, c)
	}
	for k, v := range l.cursor {
		s.Cursor[k] = v
	}
	return s
}
func (l *Ledger) Restore(s State) error {
	m := map[string]Connection{}
	var max uint64
	for _, c := range s.Connections {
		if c.ID == "" || c.Generation == 0 {
			return fmt.Errorf("invalid restored connection")
		}
		m[c.ID] = c
		if c.Revision > max {
			max = c.Revision
		}
	}
	for _, a := range s.Attempts {
		if a.ID > max {
			max = a.ID
		}
	}
	if s.Next <= max {
		s.Next = max + 1
	}
	if s.Next == 0 {
		s.Next = 1
	}
	if s.Cursor == nil {
		s.Cursor = map[string]int{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.connections = m
	l.attempts = append([]Attempt(nil), s.Attempts...)
	l.next = s.Next
	l.cursor = s.Cursor
	return nil
}
