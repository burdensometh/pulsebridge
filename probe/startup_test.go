package probe

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func startupTestPolicies() map[Kind]Policy {
	return DefaultPolicies()
}

func TestNamedStartupChecksConjunctionOrderIndependent(t *testing.T) {
	e, err := NewEvaluator(startupTestPolicies())
	if err != nil {
		t.Fatal(err)
	}
	checks := []StartupCheck{
		{Name: "http", Policy: Policy{Period: time.Second, Timeout: 500 * time.Millisecond, SuccessThreshold: 2, FailureThreshold: 6}},
		{Name: "warmup", Policy: Policy{Period: time.Second, Timeout: 500 * time.Millisecond, SuccessThreshold: 3, FailureThreshold: 6}},
	}
	if err := e.SetStartupChecks(checks); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if err := e.Register("a", 1, base); err != nil {
		t.Fatal(err)
	}

	obs := func(name string, seq uint64, at time.Time, ok bool) InstanceState {
		s, err := e.Observe(Observation{Instance: "a", Generation: 1, Kind: Startup, Name: name, Sequence: seq, StartedAt: at, FinishedAt: at.Add(10 * time.Millisecond), Success: ok})
		if err != nil {
			t.Fatalf("observe %s/%d: %v", name, seq, err)
		}
		return s
	}
	gate := func(s InstanceState) Condition { return s.Conditions[Startup] }
	row := func(s InstanceState, name string) StartupCheckState { return s.StartupChecks[name] }

	// Warmup completes first but needs 3 successes; http has not reported.
	s := obs("warmup", 1, base.Add(time.Second), true)
	if gate(s).Healthy {
		t.Fatal("startup gate open with http unproven and warmup below threshold")
	}
	if row(s, "warmup").Healthy {
		t.Fatal("warmup healthy before threshold")
	}
	s = obs("warmup", 2, base.Add(2*time.Second), true)
	if row(s, "warmup").Healthy {
		t.Fatal("warmup healthy at 2/3")
	}
	s = obs("warmup", 3, base.Add(3*time.Second), true)
	if !row(s, "warmup").Healthy {
		t.Fatal("warmup did not reach threshold")
	}
	if gate(s).Healthy {
		t.Fatal("gate open while http has no successes")
	}
	// http now reports; threshold 2.
	s = obs("http", 1, base.Add(4*time.Second), true)
	if row(s, "http").Healthy || gate(s).Healthy {
		t.Fatal("gate open after only one http success")
	}
	s = obs("http", 2, base.Add(5*time.Second), true)
	if !row(s, "http").Healthy {
		t.Fatal("http did not reach threshold")
	}
	if !gate(s).Healthy {
		t.Fatalf("gate closed after all required checks reached threshold: %+v", gate(s))
	}
	if gate(s).LastDetail == "" {
		t.Fatal("aggregate detail missing")
	}

	// The decision-relevant aggregate must match the conjunction even when
	// inspected via State (a fresh clone).
	got, ok := e.State("a")
	if !ok || !got.Conditions[Startup].Healthy {
		t.Fatalf("persisted state does not show open gate: %+v", got.Conditions[Startup])
	}
}

func TestNamedStartupChecksReverseOrderAlsoWorks(t *testing.T) {
	e, err := NewEvaluator(DefaultPolicies())
	if err != nil {
		t.Fatal(err)
	}
	if err := e.SetStartupChecks([]StartupCheck{
		{Name: "http", Policy: Policy{Period: time.Second, Timeout: time.Second, SuccessThreshold: 1, FailureThreshold: 3}},
		{Name: "warmup", Policy: Policy{Period: time.Second, Timeout: time.Second, SuccessThreshold: 1, FailureThreshold: 3}},
	}); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if err := e.Register("b", 1, base); err != nil {
		t.Fatal(err)
	}
	// http completes first.
	if _, err := e.Observe(Observation{Instance: "b", Generation: 1, Kind: Startup, Name: "http", Sequence: 1, StartedAt: base, FinishedAt: base.Add(time.Millisecond), Success: true}); err != nil {
		t.Fatal(err)
	}
	s, _ := e.State("b")
	if s.Conditions[Startup].Healthy {
		t.Fatal("gate opened after only http")
	}
	// warmup completes second.
	if _, err := e.Observe(Observation{Instance: "b", Generation: 1, Kind: Startup, Name: "warmup", Sequence: 1, StartedAt: base.Add(time.Second), FinishedAt: base.Add(time.Second).Add(time.Millisecond), Success: true}); err != nil {
		t.Fatal(err)
	}
	s, _ = e.State("b")
	if !s.Conditions[Startup].Healthy {
		t.Fatal("gate did not open when warmup finished last")
	}
}

func TestStartupConfigChangeInvalidatesOnlyChangedCheck(t *testing.T) {
	e, err := NewEvaluator(DefaultPolicies())
	if err != nil {
		t.Fatal(err)
	}
	p2 := Policy{Period: time.Second, Timeout: 500 * time.Millisecond, SuccessThreshold: 2, FailureThreshold: 6}
	if err := e.SetStartupChecks([]StartupCheck{
		{Name: "http", Policy: p2},
		{Name: "warmup", Policy: p2},
	}); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if err := e.Register("a", 1, base); err != nil {
		t.Fatal(err)
	}
	good := func(name string, seq uint64, at time.Time) {
		if _, err := e.Observe(Observation{Instance: "a", Generation: 1, Kind: Startup, Name: name, Sequence: seq, StartedAt: at, FinishedAt: at.Add(time.Millisecond), Success: true}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		seq uint64
		at  time.Time
	}{{1, base.Add(time.Second)}, {2, base.Add(2 * time.Second)}} {
		good("http", tc.seq, tc.at)
		good("warmup", tc.seq, tc.at.Add(100*time.Millisecond))
	}
	s, _ := e.State("a")
	if !s.Conditions[Startup].Healthy {
		t.Fatal("precondition: gate should be open")
	}
	httpFP := s.StartupChecks["http"].ConfigFingerprint
	warmFP := s.StartupChecks["warmup"].ConfigFingerprint
	if s.StartupChecks["http"].ConsecutiveSuccess != 2 || s.StartupChecks["warmup"].ConsecutiveSuccess != 2 {
		t.Fatal("precondition counts wrong")
	}

	// Change only http's threshold 2 -> 3.
	p3 := p2
	p3.SuccessThreshold = 3
	if err := e.SetStartupChecks([]StartupCheck{
		{Name: "http", Policy: p3},
		{Name: "warmup", Policy: p2},
	}); err != nil {
		t.Fatal(err)
	}
	s, _ = e.State("a")
	httpRow := s.StartupChecks["http"]
	warmRow := s.StartupChecks["warmup"]
	if httpRow.ConfigFingerprint == httpFP {
		t.Fatal("http fingerprint did not change")
	}
	if httpRow.Healthy || httpRow.ConsecutiveSuccess != 0 {
		t.Fatalf("changed check old success not invalidated: %+v", httpRow)
	}
	if warmRow.ConfigFingerprint != warmFP {
		t.Fatal("unchanged warmup fingerprint changed")
	}
	if !warmRow.Healthy || warmRow.ConsecutiveSuccess != 2 {
		t.Fatalf("unchanged check result not retained: %+v", warmRow)
	}
	if s.Conditions[Startup].Healthy {
		t.Fatal("gate stayed open after config invalidated http")
	}

	// Re-accumulate http under the new threshold using fresh sequence numbers
	// (the configuration boundary resets the per-check ordering fence).
	good("http", 1, base.Add(3*time.Second))
	s, _ = e.State("a")
	if s.StartupChecks["http"].Healthy || s.Conditions[Startup].Healthy {
		t.Fatal("http healthy at 1/3 under new threshold")
	}
	good("http", 2, base.Add(4*time.Second))
	s, _ = e.State("a")
	if s.StartupChecks["http"].Healthy {
		t.Fatal("http healthy at 2/3 under new threshold")
	}
	if s.Conditions[Startup].Healthy {
		t.Fatal("gate open before http met new threshold")
	}
	good("http", 3, base.Add(5*time.Second))
	s, _ = e.State("a")
	if !s.StartupChecks["http"].Healthy || !s.Conditions[Startup].Healthy {
		t.Fatal("gate did not reopen after http met new threshold")
	}
	// Warmup's retained success must not have been touched by http's cycle.
	if s.StartupChecks["warmup"].ConsecutiveSuccess != 2 || !s.StartupChecks["warmup"].Healthy {
		t.Fatalf("warmup state lost across http reconfiguration: %+v", s.StartupChecks["warmup"])
	}
}

func TestUnchangedConfigReapplyRetainsResults(t *testing.T) {
	e, err := NewEvaluator(DefaultPolicies())
	if err != nil {
		t.Fatal(err)
	}
	cfg := StartupCheck{Name: "http", Policy: Policy{Period: time.Second, Timeout: time.Second, SuccessThreshold: 2, FailureThreshold: 3}}
	if err := e.SetStartupChecks([]StartupCheck{cfg}); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if err := e.Register("a", 1, base); err != nil {
		t.Fatal(err)
	}
	for seq := uint64(1); seq <= 2; seq++ {
		if _, err := e.Observe(Observation{Instance: "a", Generation: 1, Kind: Startup, Name: "http", Sequence: seq, StartedAt: base.Add(time.Duration(seq) * time.Second), FinishedAt: base.Add(time.Duration(seq)*time.Second + time.Millisecond), Success: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.SetStartupChecks([]StartupCheck{cfg}); err != nil {
		t.Fatal(err)
	}
	s, _ := e.State("a")
	if !s.StartupChecks["http"].Healthy || s.StartupChecks["http"].ConsecutiveSuccess != 2 {
		t.Fatalf("identical config reapply discarded results: %+v", s.StartupChecks["http"])
	}
}

func TestStartupConfigValidation(t *testing.T) {
	validPolicy := Policy{Period: time.Second, Timeout: time.Second, SuccessThreshold: 2, FailureThreshold: 3}
	seed := func(t *testing.T) *Evaluator {
		t.Helper()
		e, err := NewEvaluator(DefaultPolicies())
		if err != nil {
			t.Fatal(err)
		}
		if err := e.SetStartupChecks([]StartupCheck{{Name: "http", Policy: validPolicy}}); err != nil {
			t.Fatal(err)
		}
		return e
	}
	rejectCases := []struct {
		name   string
		checks []StartupCheck
	}{
		{"empty set", nil},
		{"blank name", []StartupCheck{{Name: "  ", Policy: validPolicy}}},
		{"name with slash", []StartupCheck{{Name: "http/up", Policy: validPolicy}}},
		{"negative threshold", []StartupCheck{{Name: "x", Policy: Policy{Period: time.Second, Timeout: time.Second, SuccessThreshold: -1, FailureThreshold: 3}}}},
		{"negative timeout", []StartupCheck{{Name: "x", Policy: Policy{Period: time.Second, Timeout: -time.Second, SuccessThreshold: 2, FailureThreshold: 3}}}},
		{"duplicate names", []StartupCheck{{Name: "x", Policy: validPolicy}, {Name: "x", Policy: validPolicy}}},
	}
	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			e := seed(t)
			err := e.SetStartupChecks(tc.checks)
			if !errors.Is(err, ErrInvalidStartupCheck) {
				t.Fatalf("expected ErrInvalidStartupCheck, got %v", err)
			}
			// The previously installed valid configuration must survive a
			// rejected replacement (atomic config boundary).
			got := e.StartupChecks()
			if len(got) != 1 || got[0].Name != "http" {
				t.Fatalf("old config not retained after rejected update: %+v", got)
			}
		})
	}

	// Partial policies inherit the default startup timing/threshold values
	// rather than being rejected: configuration stays easy to express.
	e := seed(t)
	if err := e.SetStartupChecks([]StartupCheck{{Name: "warmup", Policy: Policy{SuccessThreshold: 4}}}); err != nil {
		t.Fatalf("partial policy should normalize: %v", err)
	}
	got := e.StartupChecks()
	if len(got) != 1 || got[0].Name != "warmup" {
		t.Fatalf("normalized config missing: %+v", got)
	}
	p := got[0].EffectivePolicy()
	def := DefaultPolicies()[Startup]
	if p.Period != def.Period || p.Timeout != def.Timeout || p.FailureThreshold != def.FailureThreshold || p.SuccessThreshold != 4 {
		t.Fatalf("defaults not applied to partial policy: %+v", p)
	}
}

func TestNamedObservationFences(t *testing.T) {
	e, err := NewEvaluator(DefaultPolicies())
	if err != nil {
		t.Fatal(err)
	}
	if err := e.SetStartupChecks([]StartupCheck{{Name: "http", Policy: Policy{Period: time.Second, Timeout: time.Second, SuccessThreshold: 2, FailureThreshold: 3}}}); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if err := e.Register("a", 2, base); err != nil {
		t.Fatal(err)
	}
	// Unknown check name.
	_, err = e.Observe(Observation{Instance: "a", Generation: 2, Kind: Startup, Name: "ghost", Sequence: 1, StartedAt: base, FinishedAt: base.Add(time.Millisecond), Success: true})
	if !errors.Is(err, ErrUnknownStartupCheck) {
		t.Fatalf("expected unknown check error, got %v", err)
	}
	// Stale generation.
	_, err = e.Observe(Observation{Instance: "a", Generation: 1, Kind: Startup, Name: "http", Sequence: 1, StartedAt: base, FinishedAt: base.Add(time.Millisecond), Success: true})
	if !errors.Is(err, ErrStale) {
		t.Fatalf("expected stale error, got %v", err)
	}
	// Ordering fence is per check.
	obs := func(seq uint64) {
		_, err := e.Observe(Observation{Instance: "a", Generation: 2, Kind: Startup, Name: "http", Sequence: seq, StartedAt: base.Add(time.Duration(seq) * time.Second), FinishedAt: base.Add(time.Duration(seq)*time.Second + time.Millisecond), Success: true})
		if err != nil {
			t.Fatal(err)
		}
	}
	obs(1)
	_, err = e.Observe(Observation{Instance: "a", Generation: 2, Kind: Startup, Name: "http", Sequence: 1, StartedAt: base.Add(time.Second), FinishedAt: base.Add(time.Second).Add(time.Millisecond), Success: true})
	if !errors.Is(err, ErrOutOfOrder) {
		t.Fatalf("expected out-of-order, got %v", err)
	}
	// A second named check has its own sequence space.
	_, err = e.Observe(Observation{Instance: "a", Generation: 2, Kind: Startup, Name: "other", Sequence: 1, StartedAt: base, FinishedAt: base.Add(time.Millisecond), Success: true})
	if !errors.Is(err, ErrUnknownStartupCheck) {
		t.Fatalf("expected unknown check for unconfigured second name, got %v", err)
	}
}

func TestUnnamedStartupRejectedInNamedMode(t *testing.T) {
	e, err := NewEvaluator(DefaultPolicies())
	if err != nil {
		t.Fatal(err)
	}
	if err := e.SetStartupChecks([]StartupCheck{{Name: "http", Policy: Policy{Period: time.Second, Timeout: time.Second, SuccessThreshold: 1, FailureThreshold: 3}}}); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if err := e.Register("a", 1, base); err != nil {
		t.Fatal(err)
	}
	_, err = e.Observe(Observation{Instance: "a", Generation: 1, Kind: Startup, Sequence: 1, StartedAt: base, FinishedAt: base.Add(time.Millisecond), Success: true})
	if err == nil {
		t.Fatal("unnamed startup observation accepted in named mode")
	}
}

func TestLegacyUnnamedStartupStillWorksWithoutConfig(t *testing.T) {
	e, err := NewEvaluator(DefaultPolicies())
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if err := e.Register("a", 1, base); err != nil {
		t.Fatal(err)
	}
	obs := func(seq uint64) {
		_, err := e.Observe(Observation{Instance: "a", Generation: 1, Kind: Startup, Sequence: seq, StartedAt: base.Add(time.Duration(seq) * time.Second), FinishedAt: base.Add(time.Duration(seq)*time.Second + time.Millisecond), Success: true})
		if err != nil {
			t.Fatal(err)
		}
	}
	obs(1)
	s, _ := e.State("a")
	if s.Conditions[Startup].Healthy {
		t.Fatal("legacy startup opened before threshold 2")
	}
	obs(2)
	s, _ = e.State("a")
	if !s.Conditions[Startup].Healthy {
		t.Fatal("legacy startup did not open")
	}
}

func TestStartupChecksExportRestoreRoundTrip(t *testing.T) {
	e, err := NewEvaluator(DefaultPolicies())
	if err != nil {
		t.Fatal(err)
	}
	checks := []StartupCheck{
		{Name: "warmup", Policy: Policy{Period: 2 * time.Second, Timeout: time.Second, SuccessThreshold: 3, FailureThreshold: 4}},
		{Name: "http", Policy: Policy{Period: time.Second, Timeout: 500 * time.Millisecond, SuccessThreshold: 2, FailureThreshold: 6}},
	}
	if err := e.SetStartupChecks(checks); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if err := e.Register("a", 1, base); err != nil {
		t.Fatal(err)
	}
	for name, seq := range map[string]uint64{"http": 2, "warmup": 1} {
		for i := uint64(1); i <= seq; i++ {
			if _, err := e.Observe(Observation{Instance: "a", Generation: 1, Kind: Startup, Name: name, Sequence: i, StartedAt: base.Add(time.Duration(i) * time.Second), FinishedAt: base.Add(time.Duration(i)*time.Second + time.Millisecond), Success: true}); err != nil {
				t.Fatal(err)
			}
		}
	}
	saved := e.Export()

	e2, err := NewEvaluator(DefaultPolicies())
	if err != nil {
		t.Fatal(err)
	}
	if err := e2.Restore(saved); err != nil {
		t.Fatal(err)
	}
	gotChecks := e2.StartupChecks()
	if len(gotChecks) != 2 || gotChecks[0].Name != "http" || gotChecks[1].Name != "warmup" {
		t.Fatalf("config not restored sorted: %+v", gotChecks)
	}
	if gotChecks[1].Policy.SuccessThreshold != 3 {
		t.Fatalf("policy not restored: %+v", gotChecks[1].Policy)
	}
	s, ok := e2.State("a")
	if !ok {
		t.Fatal("instance state missing after restore")
	}
	if s.StartupChecks["http"].ConsecutiveSuccess != 2 || !s.StartupChecks["http"].Healthy {
		t.Fatalf("http state not restored: %+v", s.StartupChecks["http"])
	}
	if s.StartupChecks["warmup"].ConsecutiveSuccess != 1 || s.StartupChecks["warmup"].Healthy {
		t.Fatalf("warmup state not restored: %+v", s.StartupChecks["warmup"])
	}
	if s.Conditions[Startup].Healthy {
		t.Fatal("aggregate should remain closed (warmup below threshold)")
	}
}

func TestStartupCheckJSONDurationsAndAliases(t *testing.T) {
	raw := []byte(`{"name":"http","policy":{"period":"1s","timeout":"250ms","success_threshold":2,"failure_threshold":5}}`)
	var c StartupCheck
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	p := c.EffectivePolicy()
	if p.Period != time.Second || p.Timeout != 250*time.Millisecond || p.SuccessThreshold != 2 || p.FailureThreshold != 5 {
		t.Fatalf("duration string policy not parsed: %+v", p)
	}
	if c.Fingerprint() == "" {
		t.Fatal("empty fingerprint")
	}
	// Nanosecond-number durations (checkpoint/Go-marshaled form) still parse.
	rawNum := []byte(`{"name":"http","policy":{"period":1000000000,"timeout":500000000,"success_threshold":2,"failure_threshold":6}}`)
	var c2 StartupCheck
	if err := json.Unmarshal(rawNum, &c2); err != nil {
		t.Fatal(err)
	}
	if c2.EffectivePolicy().Timeout != 500*time.Millisecond {
		t.Fatalf("numeric duration not parsed: %+v", c2.EffectivePolicy())
	}
	// Explicit required:false marks the check optional.
	rawOpt := []byte(`{"name":"metrics","required":false,"policy":{"period":"1s","timeout":"1s","success_threshold":1,"failure_threshold":1}}`)
	var c3 StartupCheck
	if err := json.Unmarshal(rawOpt, &c3); err != nil {
		t.Fatal(err)
	}
	if c3.IsRequired() {
		t.Fatal("required:false should make the check optional")
	}
}
