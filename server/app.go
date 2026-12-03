package server

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"pulsebridge/checkpoint"
	"pulsebridge/lifecycle"
	"pulsebridge/probe"
	"pulsebridge/publisher"
	"pulsebridge/qualification"
	"pulsebridge/traffic"
)

type App struct {
	mu            sync.Mutex
	Lifecycle     *lifecycle.Registry
	Probes        *probe.Evaluator
	Qualification *qualification.Engine
	Publication   *publisher.Catalog
	Traffic       *traffic.Ledger
	statePath     string
	failSave      bool
}

func New(statePath string) (*App, error) {
	p, err := probe.NewEvaluator(probe.DefaultPolicies())
	if err != nil {
		return nil, err
	}
	return &App{Lifecycle: lifecycle.NewRegistry(), Probes: p, Qualification: qualification.New(qualification.Policy{MaxObservationAge: 10 * time.Second, RequireLiveness: true}), Publication: publisher.NewCatalog(), Traffic: traffic.NewLedger(), statePath: statePath}, nil
}

func LoadOrNew(statePath string) (*App, error) {
	a, err := New(statePath)
	if err != nil {
		return nil, err
	}
	if statePath == "" {
		return a, nil
	}
	s, err := checkpoint.Load(statePath)
	if errors.Is(err, os.ErrNotExist) {
		return a, nil
	}
	if err != nil {
		return nil, err
	}
	if err := a.restore(s); err != nil {
		return nil, err
	}
	return a, nil
}

func (a *App) restore(s checkpoint.State) error {
	if err := a.Lifecycle.Restore(s.Lifecycle); err != nil {
		return err
	}
	if err := a.Probes.Restore(s.Probes); err != nil {
		return err
	}
	if err := a.Qualification.Restore(s.Qualification); err != nil {
		return err
	}
	if err := a.Publication.Restore(s.Publication); err != nil {
		return err
	}
	return a.Traffic.Restore(s.Traffic)
}
func (a *App) snapshot(at time.Time) checkpoint.State {
	return checkpoint.State{Version: checkpoint.CurrentVersion, SavedAt: at, Lifecycle: a.Lifecycle.Export(), Probes: a.Probes.Export(), Qualification: a.Qualification.Export(), Publication: a.Publication.Export(), Traffic: a.Traffic.Export()}
}
func (a *App) persist(at time.Time) error {
	if a.failSave {
		return errors.New("injected checkpoint failure")
	}
	if a.statePath == "" {
		return nil
	}
	return checkpoint.Save(a.statePath, a.snapshot(at))
}
func (a *App) InjectSaveFailure(v bool) { a.mu.Lock(); defer a.mu.Unlock(); a.failSave = v }

type CreateRequest struct {
	ID         string    `json:"id"`
	Service    string    `json:"service"`
	Address    string    `json:"address"`
	Generation uint64    `json:"generation"`
	At         time.Time `json:"at"`
}

func (a *App) Create(req CreateRequest) (lifecycle.Instance, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	i, err := a.Lifecycle.Create(req.ID, req.Service, req.Address, req.Generation, req.At)
	if err != nil {
		return i, err
	}
	i, err = a.Lifecycle.Start(req.ID, req.Generation, req.At)
	if err != nil {
		return i, err
	}
	if err := a.Probes.Register(req.ID, req.Generation, req.At); err != nil {
		return i, err
	}
	if _, err := a.reconcileLocked(req.ID, req.At); err != nil {
		return i, err
	}
	if err := a.persist(req.At); err != nil {
		return i, err
	}
	return i, nil
}

func (a *App) Observe(o probe.Observation) (qualification.Decision, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, err := a.Probes.Observe(o); err != nil {
		return qualification.Decision{}, err
	}
	d, err := a.reconcileLocked(o.Instance, o.FinishedAt)
	if err != nil {
		return d, err
	}
	if err := a.persist(o.FinishedAt); err != nil {
		return d, err
	}
	return d, nil
}
func (a *App) reconcileLocked(id string, at time.Time) (qualification.Decision, error) {
	i, ok := a.Lifecycle.Get(id)
	if !ok {
		return qualification.Decision{}, lifecycle.ErrNotFound
	}
	p, ok := a.Probes.State(id)
	if !ok {
		return qualification.Decision{}, errors.New("probe state missing")
	}
	d, err := a.Qualification.Evaluate(i, p, at)
	if err != nil {
		return d, err
	}
	if _, _, err := a.Publication.Apply(i, d, at); err != nil {
		return d, err
	}
	return d, nil
}

type TerminateRequest struct {
	ID         string        `json:"id"`
	Generation uint64        `json:"generation"`
	At         time.Time     `json:"at"`
	Grace      time.Duration `json:"grace"`
}

func (a *App) Terminate(r TerminateRequest) (lifecycle.Instance, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	i, err := a.Lifecycle.BeginTermination(r.ID, r.Generation, r.At, r.Grace)
	if err != nil {
		return i, err
	}
	if _, _, err := a.Publication.WithdrawInstance(r.ID, r.Generation, "terminating", r.At); err != nil {
		return i, err
	}
	a.Traffic.BeginDrain(r.ID, r.Generation, i.GraceDeadline)
	if err := a.persist(r.At); err != nil {
		return i, err
	}
	return i, nil
}

// CancelTerminateRequest is the caller supplied payload for cancelling an
// in-progress termination. The timestamp is the operator's observation time
// and must precede the termination grace deadline.
type CancelTerminateRequest struct {
	ID         string    `json:"id"`
	Generation uint64    `json:"generation"`
	At         time.Time `json:"at"`
}

// CancelTerminationRequest is an alias for CancelTerminateRequest, matching
// the alternative phrasing of the operation.
type CancelTerminationRequest = CancelTerminateRequest

// CancelTerminate revokes a mistakenly triggered termination before its grace
// deadline. The lifecycle phase returns to running and the instance's
// termination/deadline stamps are cleared; connections that were draining are
// restored to open while connections already closed by the deadline stay
// closed. The readiness verdict is invalidated and qualification is
// re-evaluated immediately, so the endpoint remains unpublished and new
// connections are rejected until fresh readiness observations re-confirm
// health.
func (a *App) CancelTerminate(r CancelTerminateRequest) (lifecycle.Instance, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	i, err := a.Lifecycle.CancelTermination(r.ID, r.Generation, r.At)
	if err != nil {
		return i, err
	}
	a.Traffic.CancelDrain(r.ID, r.Generation, r.At)
	if err := a.Probes.ResetReadiness(r.ID, r.Generation); err != nil {
		return i, err
	}
	if _, err := a.reconcileLocked(r.ID, r.At); err != nil {
		return i, err
	}
	if err := a.persist(r.At); err != nil {
		return i, err
	}
	return i, nil
}

// CancelTermination is the name-phrased alias for CancelTerminate.
func (a *App) CancelTermination(r CancelTerminationRequest) (lifecycle.Instance, error) {
	return a.CancelTerminate(r)
}

// CancelTerminateAt is a flat-argument convenience wrapper around
// CancelTerminate.
func (a *App) CancelTerminateAt(id string, generation uint64, at time.Time) (lifecycle.Instance, error) {
	return a.CancelTerminate(CancelTerminateRequest{ID: id, Generation: generation, At: at})
}

// CancelTerminationAt is the name-phrased flat-argument wrapper.
func (a *App) CancelTerminationAt(id string, generation uint64, at time.Time) (lifecycle.Instance, error) {
	return a.CancelTerminateAt(id, generation, at)
}

// CancelDrain is a flat-argument alias for the full cancel-termination flow.
func (a *App) CancelDrain(id string, generation uint64, at time.Time) (lifecycle.Instance, error) {
	return a.CancelTerminateAt(id, generation, at)
}

func (a *App) Advance(at time.Time) ([]traffic.Connection, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	closed := a.Traffic.Expire(at)
	for _, i := range a.Lifecycle.List() {
		if i.Phase == lifecycle.PhaseTerminating && !at.Before(i.GraceDeadline) {
			if _, err := a.Lifecycle.Stop(i.ID, i.Generation, at); err != nil {
				return closed, err
			}
		}
	}
	if err := a.persist(at); err != nil {
		return closed, err
	}
	return closed, nil
}
func (a *App) OpenConnection(id, service string, at time.Time) (traffic.Connection, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	c, err := a.Traffic.Open(id, service, at, a.Publication.Published(service))
	if err != nil {
		return c, err
	}
	if err := a.persist(at); err != nil {
		return c, err
	}
	return c, nil
}
func (a *App) CloseConnection(id, reason string, at time.Time) (traffic.Connection, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	c, err := a.Traffic.Close(id, reason, at)
	if err != nil {
		return c, err
	}
	if err := a.persist(at); err != nil {
		return c, err
	}
	return c, nil
}
func (a *App) Snapshot(at time.Time) checkpoint.State {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.snapshot(at)
}
func (a *App) Validate() error {
	for _, e := range a.Publication.Published("") {
		i, ok := a.Lifecycle.Get(e.Instance)
		if !ok {
			return fmt.Errorf("published endpoint %s has no instance", e.ID)
		}
		if i.Generation != e.Generation {
			return fmt.Errorf("published endpoint %s generation mismatch", e.ID)
		}
		d, ok := a.Qualification.Get(e.Instance)
		if !ok || !d.Eligible {
			return fmt.Errorf("published endpoint %s lacks eligible decision", e.ID)
		}
	}
	return nil
}
