package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"pulsebridge/probe"
	"pulsebridge/publisher"
	"pulsebridge/qualification"
)

var pb02StartupBase = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

func pb02NamedChecks() []probe.StartupCheck {
	return []probe.StartupCheck{
		{Name: "http", Policy: probe.Policy{Period: time.Second, Timeout: 500 * time.Millisecond, SuccessThreshold: 2, FailureThreshold: 6}},
		{Name: "warmup", Policy: probe.Policy{Period: time.Second, Timeout: 500 * time.Millisecond, SuccessThreshold: 2, FailureThreshold: 6}},
	}
}

// pb02SeedPublishedApp configures the two named startup checks, creates the
// instance and drives every gate to a published endpoint. The warmup check
// is fed before http to prove order independence at the App layer.
func pb02SeedPublishedApp(t *testing.T, statePath string) (*App, *HTTP, time.Time) {
	t.Helper()
	a, err := LoadOrNew(statePath)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHTTP(a)
	base := pb02StartupBase
	if _, err := a.ConfigureStartupChecks(pb02NamedChecks(), base); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Create(CreateRequest{ID: "a", Service: "svc", Address: "127.0.0.1:1", Generation: 1, At: base}); err != nil {
		t.Fatal(err)
	}
	obs := func(o probe.Observation) qualification.Decision {
		d, err := a.Observe(o)
		if err != nil {
			t.Fatalf("observe %s/%s/%d: %v", o.Kind, o.Name, o.Sequence, err)
		}
		return d
	}
	good := func(kind probe.Kind, name string, seq uint64, at time.Time) qualification.Decision {
		return obs(probe.Observation{Instance: "a", Generation: 1, Kind: kind, Name: name, Sequence: seq, StartedAt: at, FinishedAt: at.Add(time.Millisecond), Success: true})
	}
	// Warmup completes first (2/2).
	good(probe.Startup, "warmup", 1, base.Add(1*time.Second))
	good(probe.Startup, "warmup", 2, base.Add(2*time.Second))
	if got := a.Publication.Published("svc"); len(got) != 0 {
		t.Fatalf("published before http check passed: %+v", got)
	}
	// HTTP startup completes second (2/2) -> startup gate opens.
	good(probe.Startup, "http", 1, base.Add(3*time.Second))
	d := good(probe.Startup, "http", 2, base.Add(4*time.Second))
	if d.Reason != qualification.ReasonReadinessFailed {
		t.Fatalf("expected readiness_pending after startup conjunction, got %s (%+v)", d.Reason, d)
	}
	// Readiness threshold 2.
	good(probe.Readiness, "", 1, base.Add(5*time.Second))
	d = good(probe.Readiness, "", 2, base.Add(6*time.Second))
	if d.Reason != qualification.ReasonLivenessFailed {
		t.Fatalf("expected liveness_failed, got %s", d.Reason)
	}
	// Liveness threshold 1 -> fully eligible and published.
	d = good(probe.Liveness, "", 1, base.Add(7*time.Second))
	if !d.Eligible || d.Reason != qualification.ReasonEligible {
		t.Fatalf("final decision not eligible: %+v", d)
	}
	if len(d.StartupChecks) != 2 || !d.StartupChecks["http"].Healthy || !d.StartupChecks["warmup"].Healthy {
		t.Fatalf("decision startup breakdown wrong: %+v", d.StartupChecks)
	}
	if got := a.Publication.Published("svc"); len(got) != 1 || !got[0].Published {
		t.Fatalf("endpoint not published after all checks: %+v", got)
	}
	return a, h, base
}

func pb02HTTPDo(t *testing.T, h *HTTP, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var rdr *bytes.Reader
	if b, ok := body.([]byte); ok {
		rdr = bytes.NewReader(b)
	} else {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rdr = bytes.NewReader(b)
	}
	r := httptest.NewRequest(method, path, rdr)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestHTTPNamedStartupFlowPublishesAfterBothChecks(t *testing.T) {
	a, h, base := pb02SeedPublishedApp(t, "")

	// HTTP GET endpoints exposes the published revision.
	w := pb02HTTPDo(t, h, http.MethodGet, "/v1/endpoints?service=svc", nil)
	if w.Code != 200 {
		t.Fatalf("GET endpoints status %d: %s", w.Code, w.Body.String())
	}
	var endpoints []map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &endpoints); err != nil {
		t.Fatal(err)
	}
	if len(endpoints) != 1 || endpoints[0]["published"] != true {
		t.Fatalf("unexpected endpoints: %s", w.Body.String())
	}

	// Configuration is visible over HTTP and sorted by name.
	w = pb02HTTPDo(t, h, http.MethodGet, "/v1/startup-checks", nil)
	if w.Code != 200 {
		t.Fatalf("GET startup-checks: %d %s", w.Code, w.Body.String())
	}
	var checks []probe.StartupCheck
	if err := json.Unmarshal(w.Body.Bytes(), &checks); err != nil {
		t.Fatal(err)
	}
	if len(checks) != 2 || checks[0].Name != "http" || checks[1].Name != "warmup" {
		t.Fatalf("startup config response wrong: %+v", checks)
	}

	// Snapshot carries both configuration and per-instance runtime rows.
	w = pb02HTTPDo(t, h, http.MethodGet, "/v1/snapshot?at="+base.Add(8*time.Second).Format(time.RFC3339Nano), nil)
	if w.Code != 200 {
		t.Fatalf("snapshot: %d", w.Code)
	}
	var snap struct {
		Probes struct {
			StartupChecks []probe.StartupCheck `json:"startup_checks"`
			Instances     []struct {
				Instance      string                             `json:"instance"`
				StartupChecks map[string]probe.StartupCheckState `json:"startup_checks"`
			} `json:"instances"`
		} `json:"probes"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if len(snap.Probes.StartupChecks) != 2 {
		t.Fatalf("snapshot missing startup config: %+v", snap.Probes.StartupChecks)
	}
	if len(snap.Probes.Instances) != 1 || len(snap.Probes.Instances[0].StartupChecks) != 2 {
		t.Fatalf("snapshot missing per-check runtime state: %+v", snap.Probes.Instances)
	}
	rows := snap.Probes.Instances[0].StartupChecks
	if !rows["http"].Healthy || rows["http"].ConsecutiveSuccess != 2 ||
		!rows["warmup"].Healthy || rows["warmup"].ConsecutiveSuccess != 2 {
		t.Fatalf("snapshot check rows wrong: %+v", rows)
	}

	// Healthz validates the published invariant.
	w = pb02HTTPDo(t, h, http.MethodGet, "/healthz", nil)
	if w.Code != 200 {
		t.Fatalf("healthz should be ok with a valid published endpoint: %d %s", w.Code, w.Body.String())
	}
	_ = a
}

func TestHTTPStartupConfigChangeWithdrawsAndRepublishes(t *testing.T) {
	a, _, base := pb02SeedPublishedApp(t, "")

	// Change only http's threshold from 2 to 3.
	changed := pb02NamedChecks()
	changed[0].Policy.SuccessThreshold = 3 // http is first after sort? payload order is http, warmup
	if _, err := a.ConfigureStartupChecks(changed, base.Add(8*time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := a.Publication.Published("svc"); len(got) != 0 {
		t.Fatalf("endpoint still published after config invalidated http: %+v", got)
	}
	all := a.Publication.All()
	var ep *publisher.Endpoint
	for i := range all {
		if all[i].Instance == "a" {
			ep = &all[i]
		}
	}
	if ep == nil || ep.Published || ep.Reason != string(qualification.ReasonStartupPending) {
		t.Fatalf("catalog endpoint should be withdrawn with startup_pending: %+v", all)
	}
	st, _ := a.Probes.State("a")
	if st.StartupChecks["http"].Healthy || st.StartupChecks["http"].ConsecutiveSuccess != 0 {
		t.Fatalf("http old success not invalidated: %+v", st.StartupChecks["http"])
	}
	if !st.StartupChecks["warmup"].Healthy || st.StartupChecks["warmup"].ConsecutiveSuccess != 2 {
		t.Fatalf("warmup result should be retained: %+v", st.StartupChecks["warmup"])
	}
	if st.Conditions[probe.Startup].Healthy {
		t.Fatal("aggregate startup gate should be closed")
	}

	// Two fresh http successes are insufficient under threshold 3.
	obs := func(seq uint64, at time.Time) {
		if _, err := a.Observe(probe.Observation{Instance: "a", Generation: 1, Kind: probe.Startup, Name: "http", Sequence: seq, StartedAt: at, FinishedAt: at.Add(time.Millisecond), Success: true}); err != nil {
			t.Fatal(err)
		}
	}
	obs(1, base.Add(9*time.Second))
	obs(2, base.Add(10*time.Second))
	if got := a.Publication.Published("svc"); len(got) != 0 {
		t.Fatal("republished after only 2/3 new http successes")
	}
	obs(3, base.Add(11*time.Second))
	got := a.Publication.Published("svc")
	if len(got) != 1 || !got[0].Published {
		t.Fatalf("endpoint did not republish after http reached new threshold: %+v", got)
	}
	st, _ = a.Probes.State("a")
	if st.StartupChecks["warmup"].ConsecutiveSuccess != 2 || !st.StartupChecks["warmup"].Healthy {
		t.Fatalf("warmup retained state disturbed by http re-run: %+v", st.StartupChecks["warmup"])
	}
}

func TestHTTPStartupConfigEndpointsAndAtomicRejection(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	h := NewHTTP(a)
	// Initially empty configuration.
	w := pb02HTTPDo(t, h, http.MethodGet, "/v1/startup-checks", nil)
	if w.Code != 200 || w.Body.String() != "[]\n" {
		t.Fatalf("expected empty list, got %d %q", w.Code, w.Body.String())
	}

	// Bare array body with duration strings (friendlier JSON form).
	body := []byte(`[
	  {"name":"http","policy":{"period":"1s","timeout":"500ms","success_threshold":2,"failure_threshold":6}},
	  {"name":"warmup","policy":{"period":"1s","timeout":"500ms","success_threshold":2,"failure_threshold":6}}
	]`)
	w = pb02HTTPDo(t, h, http.MethodPut, "/v1/startup-checks", body)
	if w.Code != 200 {
		t.Fatalf("PUT bare array failed: %d %s", w.Code, w.Body.String())
	}
	var got []probe.StartupCheck
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got) != 2 {
		t.Fatalf("bad PUT response: %s err=%v", w.Body.String(), err)
	}

	// Object envelope form with caller timestamp.
	env := map[string]any{
		"at":     pb02StartupBase.Format(time.RFC3339Nano),
		"checks": pb02NamedChecks(),
	}
	w = pb02HTTPDo(t, h, http.MethodPost, "/v1/startup-checks", env)
	if w.Code != 200 {
		t.Fatalf("POST envelope failed: %d %s", w.Code, w.Body.String())
	}

	// Singleton upsert via path, using the alias route.
	single := map[string]any{"policy": probe.Policy{Period: time.Second, Timeout: time.Second, SuccessThreshold: 1, FailureThreshold: 3}}
	w = pb02HTTPDo(t, h, http.MethodPut, "/v1/startup-config/warmup", single)
	if w.Code != 200 {
		t.Fatalf("singleton upsert failed: %d %s", w.Code, w.Body.String())
	}
	var one probe.StartupCheck
	if err := json.Unmarshal(w.Body.Bytes(), &one); err != nil || one.Name != "warmup" || one.Policy.SuccessThreshold != 1 {
		t.Fatalf("singleton response wrong: %s", w.Body.String())
	}
	w = pb02HTTPDo(t, h, http.MethodGet, "/v1/startup-config/warmup", nil)
	if w.Code != 200 {
		t.Fatalf("GET alias item failed: %d", w.Code)
	}

	// Invalid full replacement (empty name) is rejected with 400 and the
	// active configuration is untouched.
	bad := []byte(`[{"name":"  ","policy":{"period":"1s","timeout":"1s","success_threshold":2,"failure_threshold":3}}]`)
	w = pb02HTTPDo(t, h, http.MethodPut, "/v1/startup-checks", bad)
	if w.Code != 400 {
		t.Fatalf("expected 400 for invalid config, got %d: %s", w.Code, w.Body.String())
	}
	w = pb02HTTPDo(t, h, http.MethodGet, "/v1/startup-checks", nil)
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	var current []probe.StartupCheck
	if err := json.Unmarshal(w.Body.Bytes(), &current); err != nil {
		t.Fatal(err)
	}
	names := map[string]int{}
	for _, c := range current {
		names[c.Name] = c.Policy.SuccessThreshold
	}
	if len(names) != 2 || names["http"] != 2 || names["warmup"] != 1 {
		t.Fatalf("config changed despite rejected update: %+v", names)
	}

	// Unknown check observation is a 404-class domain error via status mapping.
	a2, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	h2 := NewHTTP(a2)
	base := pb02StartupBase
	if _, err := a2.Create(CreateRequest{ID: "z", Service: "s", Address: "127.0.0.1:2", Generation: 1, At: base}); err != nil {
		t.Fatal(err)
	}
	obsBody := map[string]any{
		"instance": "z", "generation": 1, "kind": "startup", "name": "ghost",
		"sequence": 1, "started_at": base.Format(time.RFC3339Nano),
		"finished_at": base.Add(time.Millisecond).Format(time.RFC3339Nano), "success": true,
	}
	w = pb02HTTPDo(t, h2, http.MethodPost, "/v1/observations", obsBody)
	if w.Code != 404 {
		t.Fatalf("unknown startup check observation expected 404, got %d: %s", w.Code, w.Body.String())
	}

	// DELETE a check.
	w = pb02HTTPDo(t, h, http.MethodDelete, "/v1/startup-checks/http", nil)
	if w.Code != 200 {
		t.Fatalf("delete failed: %d %s", w.Code, w.Body.String())
	}
	w = pb02HTTPDo(t, h, http.MethodGet, "/v1/startup-checks/http", nil)
	if w.Code != 404 {
		t.Fatalf("deleted check expected 404, got %d", w.Code)
	}
}

func TestNamedStartupCheckCheckpointRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	a, _, base := pb02SeedPublishedApp(t, path)
	if err := a.Validate(); err != nil {
		t.Fatalf("validate before restart: %v", err)
	}

	// Restart from the checkpoint: configuration, per-check progress and the
	// published endpoint must all survive.
	a2, err := LoadOrNew(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := a2.Validate(); err != nil {
		t.Fatalf("validate after restart: %v", err)
	}
	checks := a2.StartupChecks()
	if len(checks) != 2 {
		t.Fatalf("startup config not restored: %+v", checks)
	}
	st, ok := a2.Probes.State("a")
	if !ok {
		t.Fatal("probe state missing after restart")
	}
	if !st.StartupChecks["http"].Healthy || st.StartupChecks["http"].ConsecutiveSuccess != 2 ||
		!st.StartupChecks["warmup"].Healthy || st.StartupChecks["warmup"].ConsecutiveSuccess != 2 {
		t.Fatalf("check progress not restored: %+v", st.StartupChecks)
	}
	if got := a2.Publication.Published("svc"); len(got) != 1 {
		t.Fatalf("published endpoint not restored: %+v", got)
	}

	// A configuration change after restart invalidates only http and is
	// persisted; a second restart must keep the withdrawal and the retained
	// warmup result.
	changed := pb02NamedChecks()
	changed[0].Policy.SuccessThreshold = 3 // http is the first payload entry
	if _, err := a2.ConfigureStartupChecks(changed, base.Add(8*time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := a2.Publication.Published("svc"); len(got) != 0 {
		t.Fatalf("expected withdrawal after reconfiguration: %+v", got)
	}

	a3, err := LoadOrNew(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := a3.Validate(); err != nil {
		t.Fatalf("validate after second restart: %v", err)
	}
	st3, _ := a3.Probes.State("a")
	if st3.StartupChecks["http"].Healthy || st3.StartupChecks["http"].ConsecutiveSuccess != 0 {
		t.Fatalf("invalidated http state not persisted: %+v", st3.StartupChecks["http"])
	}
	if !st3.StartupChecks["warmup"].Healthy || st3.StartupChecks["warmup"].ConsecutiveSuccess != 2 {
		t.Fatalf("retained warmup state not persisted: %+v", st3.StartupChecks["warmup"])
	}
	if st3.Conditions[probe.Startup].Healthy {
		t.Fatal("restored aggregate gate should be closed")
	}
	if got := a3.Publication.Published("svc"); len(got) != 0 {
		t.Fatalf("withdrawn publication not persisted: %+v", got)
	}
}

func TestHalfConfigSetNeverPublishes(t *testing.T) {
	// A new required check added to the set while the instance is already
	// running under the old set must keep the endpoint withdrawn until the
	// new check reaches its threshold.
	a, _, base := pb02SeedPublishedApp(t, "")
	if len(a.Publication.Published("svc")) != 1 {
		t.Fatal("precondition: published")
	}
	expanded := append(pb02NamedChecks(), probe.StartupCheck{
		Name:   "metrics",
		Policy: probe.Policy{Period: time.Second, Timeout: 500 * time.Millisecond, SuccessThreshold: 1, FailureThreshold: 3},
	})
	if _, err := a.ConfigureStartupChecks(expanded, base.Add(8*time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := a.Publication.Published("svc"); len(got) != 0 {
		t.Fatalf("published on half-configured expanded set: %+v", got)
	}
	st, _ := a.Probes.State("a")
	if _, ok := st.StartupChecks["metrics"]; !ok {
		t.Fatal("new check row not materialized")
	}
	if st.StartupChecks["metrics"].Healthy {
		t.Fatal("new check healthy without observations")
	}
	// One successful metrics observation meets threshold 1 -> full set again.
	if _, err := a.Observe(probe.Observation{Instance: "a", Generation: 1, Kind: probe.Startup, Name: "metrics", Sequence: 1, StartedAt: base.Add(9 * time.Second), FinishedAt: base.Add(9*time.Second + time.Millisecond), Success: true}); err != nil {
		t.Fatal(err)
	}
	if got := a.Publication.Published("svc"); len(got) != 1 {
		t.Fatalf("endpoint not republished after final required check: %+v", got)
	}
}
