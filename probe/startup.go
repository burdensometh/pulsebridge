package probe

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

var (
	// ErrInvalidStartupCheck is returned when a named startup sub-check
	// configuration is missing a name or carries an invalid policy.
	ErrInvalidStartupCheck = errors.New("invalid startup sub-check configuration")
	// ErrUnknownStartupCheck is returned for observations or management calls
	// that reference a startup check name absent from the active configuration.
	ErrUnknownStartupCheck = errors.New("unknown startup sub-check")
)

// StartupCheck is the configuration of one named startup sub-check.
//
// A startup sub-check models one independent prerequisite of service
// startup, for example the HTTP listener becoming ready ("http") or a local
// dependency finishing warm-up ("warmup"). The startup gate unlocks only
// after every configured check has reached its SuccessThreshold of
// consecutive successful observations under its current configuration. The
// checks may complete in any order.
//
// Every configured check belongs to the required startup conjunction by
// default. A check may be marked Optional (or send "required": false over
// JSON) to report without gating readiness.
//
// Policy is the canonical threshold/timing configuration. The flat duration
// and threshold fields are accepted as an alternative, friendlier JSON shape
// and override the corresponding Policy fields when non-zero.
type StartupCheck struct {
	Name     string `json:"name"`
	Policy   Policy `json:"policy"`
	Required bool   `json:"required,omitempty"`
	Optional bool   `json:"optional,omitempty"`

	Period           time.Duration `json:"period,omitempty"`
	Timeout          time.Duration `json:"timeout,omitempty"`
	SuccessThreshold int           `json:"success_threshold,omitempty"`
	FailureThreshold int           `json:"failure_threshold,omitempty"`
	InitialDelay     time.Duration `json:"initial_delay,omitempty"`
}

// UnmarshalJSON accepts both the canonical nested "policy" object and flat
// policy fields, and accepts durations as either nanosecond numbers (the
// native Go encoding) or Go duration strings such as "500ms". It also maps
// an explicit "required": false to the Optional marker.
func (c *StartupCheck) UnmarshalJSON(data []byte) error {
	type alias StartupCheck
	aux := struct {
		alias
		Required *bool `json:"required"`
	}{}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&aux); err != nil {
		return err
	}
	*c = StartupCheck(aux.alias)
	if aux.Required != nil {
		c.Required = *aux.Required
		if !*aux.Required {
			c.Optional = true
		}
	}
	return nil
}

// EffectivePolicy returns the validated policy for the check, filling any
// unset timing/threshold fields from the default startup policy and applying
// the flat convenience fields as overrides.
func (c StartupCheck) EffectivePolicy() Policy {
	d := DefaultPolicies()[Startup]
	p := c.Policy
	if p.Period == 0 {
		p.Period = d.Period
	}
	if p.Timeout == 0 {
		p.Timeout = d.Timeout
	}
	if p.SuccessThreshold == 0 {
		p.SuccessThreshold = d.SuccessThreshold
	}
	if p.FailureThreshold == 0 {
		p.FailureThreshold = d.FailureThreshold
	}
	if p.InitialDelay == 0 {
		p.InitialDelay = d.InitialDelay
	}
	if c.Period != 0 {
		p.Period = c.Period
	}
	if c.Timeout != 0 {
		p.Timeout = c.Timeout
	}
	if c.SuccessThreshold != 0 {
		p.SuccessThreshold = c.SuccessThreshold
	}
	if c.FailureThreshold != 0 {
		p.FailureThreshold = c.FailureThreshold
	}
	if c.InitialDelay != 0 {
		p.InitialDelay = c.InitialDelay
	}
	return p
}

// IsRequired reports whether the check participates in the startup
// conjunction. Configured checks are required unless explicitly optional.
func (c StartupCheck) IsRequired() bool { return !c.Optional }

// Fingerprint is a stable hash of the effective configuration. Runtime
// state stores the fingerprint it was earned under; a mismatch means the
// check's old successes were earned under a changed configuration and must
// be invalidated.
func (c StartupCheck) Fingerprint() string {
	p := c.EffectivePolicy()
	canonical := fmt.Sprintf("%s|required=%t|period=%d|timeout=%d|succ=%d|fail=%d|delay=%d",
		c.Name, c.IsRequired(), int64(p.Period), int64(p.Timeout),
		p.SuccessThreshold, p.FailureThreshold, int64(p.InitialDelay))
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:])
}

// StartupCheckState is the per-instance runtime condition of one named
// startup sub-check.
type StartupCheckState struct {
	Name               string    `json:"name"`
	ConfigFingerprint  string    `json:"config_fingerprint"`
	Required           bool      `json:"required"`
	SuccessThreshold   int       `json:"success_threshold"`
	Known              bool      `json:"known"`
	Healthy            bool      `json:"healthy"`
	ConsecutiveSuccess int       `json:"consecutive_success"`
	ConsecutiveFailure int       `json:"consecutive_failure"`
	LastSequence       uint64    `json:"last_sequence"`
	LastTransition     time.Time `json:"last_transition"`
	LastObservation    time.Time `json:"last_observation"`
	LastDetail         string    `json:"last_detail,omitempty"`
}

// UnmarshalJSON on Policy tolerates duration values encoded as either
// nanosecond integers (checkpoint format) or duration strings ("1s").
func (p *Policy) UnmarshalJSON(data []byte) error {
	var aux struct {
		Period           json.RawMessage `json:"period"`
		Timeout          json.RawMessage `json:"timeout"`
		InitialDelay     json.RawMessage `json:"initial_delay"`
		SuccessThreshold int             `json:"success_threshold"`
		FailureThreshold int             `json:"failure_threshold"`
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	np := Policy{SuccessThreshold: aux.SuccessThreshold, FailureThreshold: aux.FailureThreshold}
	var err error
	if len(aux.Period) > 0 {
		if np.Period, err = parseDurationJSON(aux.Period); err != nil {
			return fmt.Errorf("period: %w", err)
		}
	}
	if len(aux.Timeout) > 0 {
		if np.Timeout, err = parseDurationJSON(aux.Timeout); err != nil {
			return fmt.Errorf("timeout: %w", err)
		}
	}
	if len(aux.InitialDelay) > 0 {
		if np.InitialDelay, err = parseDurationJSON(aux.InitialDelay); err != nil {
			return fmt.Errorf("initial_delay: %w", err)
		}
	}
	*p = np
	return nil
}

// UnmarshalJSON accepts the canonical "name" field used for a named startup
// sub-check as well as a few common alternative keys ("check", "check_name",
// "subcheck", "sub_check", "startup_check"), and preserves strict rejection
// of unknown fields at the HTTP boundary.
func (o *Observation) UnmarshalJSON(data []byte) error {
	type alias Observation
	aux := struct {
		alias
		Check        string `json:"check"`
		CheckName    string `json:"check_name"`
		SubCheck     string `json:"subcheck"`
		SubCheckName string `json:"sub_check"`
		StartupCheck string `json:"startup_check"`
	}{}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&aux); err != nil {
		return err
	}
	*o = Observation(aux.alias)
	if o.Name == "" {
		switch {
		case aux.Check != "":
			o.Name = aux.Check
		case aux.CheckName != "":
			o.Name = aux.CheckName
		case aux.SubCheck != "":
			o.Name = aux.SubCheck
		case aux.SubCheckName != "":
			o.Name = aux.SubCheckName
		case aux.StartupCheck != "":
			o.Name = aux.StartupCheck
		}
	}
	return nil
}

func parseDurationJSON(raw json.RawMessage) (time.Duration, error) {
	s := strings.TrimSpace(string(raw))
	if len(s) == 0 || s == "null" {
		return 0, nil
	}
	if s[0] == '"' {
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return 0, err
		}
		d, err := time.ParseDuration(text)
		if err != nil {
			return 0, err
		}
		return d, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, err
	}
	return time.Duration(n), nil
}

func validateStartupCheck(c StartupCheck) (StartupCheck, error) {
	c.Name = strings.TrimSpace(c.Name)
	if c.Name == "" {
		return c, fmt.Errorf("%w: name is required", ErrInvalidStartupCheck)
	}
	if strings.ContainsAny(c.Name, "/ \t\r\n") {
		return c, fmt.Errorf("%w: name %q must be a single path-safe token", ErrInvalidStartupCheck, c.Name)
	}
	p := c.EffectivePolicy()
	if err := validatePolicy(p); err != nil {
		return c, fmt.Errorf("%w %q: %v", ErrInvalidStartupCheck, c.Name, err)
	}
	c.Policy = p
	return c, nil
}

func newStartupCheckState(cfg StartupCheck, fingerprint string) StartupCheckState {
	return StartupCheckState{
		Name:              cfg.Name,
		ConfigFingerprint: fingerprint,
		Required:          cfg.IsRequired(),
		SuccessThreshold:  cfg.Policy.SuccessThreshold,
	}
}

// SetStartupChecks atomically replaces the complete set of named startup
// sub-check configurations. The whole set is validated before anything is
// installed, so an invalid or partial configuration never reaches the gate.
//
// For every existing instance, checks whose effective configuration changed
// are reset (their prior successes are invalidated); checks whose
// fingerprint is unchanged keep their accumulated results; checks absent
// from the new set are removed; newly added checks start unproven. The
// aggregate startup condition is recomputed for every instance.
func (e *Evaluator) SetStartupChecks(checks []StartupCheck) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(checks) == 0 {
		return fmt.Errorf("%w: at least one named startup sub-check is required", ErrInvalidStartupCheck)
	}
	next := make(map[string]StartupCheck, len(checks))
	for _, c := range checks {
		nc, err := validateStartupCheck(c)
		if err != nil {
			return err
		}
		if _, exists := next[nc.Name]; exists {
			return fmt.Errorf("%w: duplicate name %q", ErrInvalidStartupCheck, nc.Name)
		}
		next[nc.Name] = nc
	}
	e.startupChecks = next
	for id := range e.states {
		st := e.states[id]
		e.syncStartupChecksLocked(&st)
		e.recomputeStartupLocked(&st, time.Time{})
		e.states[id] = st
	}
	return nil
}

// UpsertStartupCheck inserts or replaces a single named check configuration.
// Replacing one check invalidates only that check's prior successes; all
// other checks retain their state.
func (e *Evaluator) UpsertStartupCheck(check StartupCheck) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	nc, err := validateStartupCheck(check)
	if err != nil {
		return err
	}
	if e.startupChecks == nil {
		e.startupChecks = map[string]StartupCheck{}
	}
	e.startupChecks[nc.Name] = nc
	for id := range e.states {
		st := e.states[id]
		e.syncStartupChecksLocked(&st)
		e.recomputeStartupLocked(&st, time.Time{})
		e.states[id] = st
	}
	return nil
}

// RemoveStartupCheck deletes a named check from the required set and drops
// its per-instance runtime state.
func (e *Evaluator) RemoveStartupCheck(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.startupChecks[name]; !ok {
		return fmt.Errorf("%w: %q", ErrUnknownStartupCheck, name)
	}
	delete(e.startupChecks, name)
	for id := range e.states {
		st := e.states[id]
		if st.StartupChecks != nil {
			delete(st.StartupChecks, name)
		}
		e.recomputeStartupLocked(&st, time.Time{})
		e.states[id] = st
	}
	return nil
}

// StartupChecks returns the active configuration sorted by name.
func (e *Evaluator) StartupChecks() []StartupCheck {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]StartupCheck, 0, len(e.startupChecks))
	for _, c := range e.startupChecks {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// StartupCheck returns one active configuration by name.
func (e *Evaluator) StartupCheck(name string) (StartupCheck, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	c, ok := e.startupChecks[name]
	return c, ok
}

// syncStartupChecksLocked aligns an instance's per-check runtime rows with
// the active configuration. Caller holds e.mu (write lock).
func (e *Evaluator) syncStartupChecksLocked(st *InstanceState) {
	if st.StartupChecks == nil {
		st.StartupChecks = map[string]StartupCheckState{}
	}
	for name, cfg := range e.startupChecks {
		fp := cfg.Fingerprint()
		row, ok := st.StartupChecks[name]
		if !ok {
			st.StartupChecks[name] = newStartupCheckState(cfg, fp)
			continue
		}
		if row.ConfigFingerprint != fp {
			// The configuration of this check changed: successes accumulated
			// under the old threshold/policy no longer count.
			st.StartupChecks[name] = newStartupCheckState(cfg, fp)
			continue
		}
		// Unchanged configuration: preserve consecutive counts and history,
		// only refresh the reported configuration snapshot.
		row.Name = name
		row.Required = cfg.IsRequired()
		row.SuccessThreshold = cfg.Policy.SuccessThreshold
		st.StartupChecks[name] = row
	}
	for name := range st.StartupChecks {
		if _, ok := e.startupChecks[name]; !ok {
			delete(st.StartupChecks, name)
		}
	}
}

// recomputeStartupLocked folds the required named checks into the aggregate
// startup Condition that qualification gates on. The gate is an
// order-independent conjunction: every required check must be healthy under
// its current configuration fingerprint. Caller holds e.mu.
func (e *Evaluator) recomputeStartupLocked(st *InstanceState, at time.Time) {
	agg := st.Conditions[Startup]
	agg.Known = true

	names := make([]string, 0, len(e.startupChecks))
	for name := range e.startupChecks {
		names = append(names, name)
	}
	sort.Strings(names)

	healthy := true
	required := 0
	var maxSequence uint64
	var lastObservation time.Time
	var pending []string
	for _, name := range names {
		cfg := e.startupChecks[name]
		row := st.StartupChecks[name]
		if row.LastSequence > maxSequence {
			maxSequence = row.LastSequence
		}
		if row.LastObservation.After(lastObservation) {
			lastObservation = row.LastObservation
		}
		if !cfg.IsRequired() {
			continue
		}
		required++
		if row.ConfigFingerprint != cfg.Fingerprint() || !row.Healthy {
			healthy = false
			pending = append(pending, fmt.Sprintf("%s %d/%d", name, row.ConsecutiveSuccess, cfg.Policy.SuccessThreshold))
		}
	}
	if required == 0 {
		healthy = true
	}

	wasHealthy := agg.Healthy
	agg.Healthy = healthy
	agg.LastSequence = maxSequence
	if !lastObservation.IsZero() {
		agg.LastObservation = lastObservation
	}
	switch {
	case len(pending) > 0:
		agg.LastDetail = "startup sub-checks pending: " + strings.Join(pending, ", ")
	case len(names) > 0:
		agg.LastDetail = "all startup sub-checks reached threshold"
	}
	if wasHealthy != healthy || agg.LastTransition.IsZero() {
		if !at.IsZero() {
			agg.LastTransition = at
		}
	}
	st.Conditions[Startup] = agg
}

// observeStartupNamed records one observation against a named startup
// sub-check and advances that check's threshold state.
func (e *Evaluator) observeStartupNamed(o Observation) (InstanceState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	st, ok := e.states[o.Instance]
	if !ok {
		return InstanceState{}, errors.New("probe instance not registered")
	}
	if st.Generation != o.Generation {
		return InstanceState{}, fmt.Errorf("%w: current=%d supplied=%d", ErrStale, st.Generation, o.Generation)
	}
	cfg, ok := e.startupChecks[o.Name]
	if !ok {
		return InstanceState{}, fmt.Errorf("%w: %q", ErrUnknownStartupCheck, o.Name)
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

	fingerprint := cfg.Fingerprint()
	row := st.StartupChecks[o.Name]
	if row.ConfigFingerprint != fingerprint {
		// Defensive lazy invalidation (config is normally synced by the
		// configuration setters; this also covers restored/edge states).
		row = newStartupCheckState(cfg, fingerprint)
	}
	if o.Sequence <= row.LastSequence {
		return InstanceState{}, fmt.Errorf("%w: startup check %s current=%d supplied=%d", ErrOutOfOrder, o.Name, row.LastSequence, o.Sequence)
	}

	policy := cfg.Policy
	effective := o.Success && o.Latency <= policy.Timeout
	wasHealthy := row.Healthy
	row.Known = true
	row.ConfigFingerprint = fingerprint
	row.Required = cfg.IsRequired()
	row.SuccessThreshold = policy.SuccessThreshold
	row.LastSequence = o.Sequence
	row.LastObservation = o.FinishedAt
	row.LastDetail = o.Detail
	if effective {
		row.ConsecutiveSuccess++
		row.ConsecutiveFailure = 0
		if row.ConsecutiveSuccess >= policy.SuccessThreshold {
			row.Healthy = true
		}
	} else {
		row.ConsecutiveFailure++
		row.ConsecutiveSuccess = 0
		if row.ConsecutiveFailure >= policy.FailureThreshold {
			row.Healthy = false
		}
	}
	if wasHealthy != row.Healthy || row.LastTransition.IsZero() {
		row.LastTransition = o.FinishedAt
	}
	if st.StartupChecks == nil {
		st.StartupChecks = map[string]StartupCheckState{}
	}
	st.StartupChecks[o.Name] = row

	e.recomputeStartupLocked(&st, o.FinishedAt)
	e.states[o.Instance] = st
	return cloneState(st), nil
}
