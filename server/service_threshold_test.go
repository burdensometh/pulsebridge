package server

import (
	"testing"
	"time"

	"pulsebridge/checkpoint"
	"pulsebridge/lifecycle"
	"pulsebridge/probe"
	"pulsebridge/publisher"
	"pulsebridge/qualification"
	"pulsebridge/traffic"
)

type svcFixture struct {
	t    *testing.T
	app  *App
	base time.Time
	seq  map[string]uint64
}

func newServiceFixture(t *testing.T, service string, minHealthy int) *svcFixture {
	t.Helper()
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := a.SetServicePolicy(service, minHealthy, base); err != nil {
		t.Fatal(err)
	}
	return &svcFixture{t: t, app: a, base: base, seq: map[string]uint64{}}
}

func (f *svcFixture) create(id, service, address string, generation uint64, at time.Time) {
	f.t.Helper()
	if _, err := f.app.Create(CreateRequest{ID: id, Service: service, Address: address, Generation: generation, At: at}); err != nil {
		f.t.Fatal(err)
	}
}

// healthy drives an instance through startup, readiness and liveness at
// successive seconds so it becomes individually eligible.
func (f *svcFixture) healthy(id, service, address string, generation uint64, at time.Time) {
	f.t.Helper()
	if _, ok := f.app.Lifecycle.Get(id); !ok {
		f.create(id, service, address, generation, at)
	}
	for _, o := range []struct {
		kind probe.Kind
		n    int
	}{
		{probe.Startup, 2},
		{probe.Readiness, 2},
		{probe.Liveness, 1},
	} {
		for i := 0; i < o.n; i++ {
			f.seq[id]++
			seq := f.seq[id]
			when := at.Add(time.Duration(seq) * time.Second)
			_, err := f.app.Observe(probe.Observation{Instance: id, Generation: generation, Kind: o.kind, Sequence: seq, StartedAt: when, FinishedAt: when.Add(time.Millisecond), Success: true})
			if err != nil {
				f.t.Fatal(err)
			}
		}
	}
}

func (f *svcFixture) mustInstance(id string) lifecycle.Instance {
	f.t.Helper()
	i, ok := f.app.Lifecycle.Get(id)
	if !ok {
		f.t.Fatalf("missing instance %s", id)
	}
	return i
}

func (f *svcFixture) mustDecision(id string) qualification.Decision {
	f.t.Helper()
	d, ok := f.app.Qualification.Get(id)
	if !ok {
		f.t.Fatalf("missing decision %s", id)
	}
	return d
}

func publishedFor(app *App, service string) map[string]bool {
	out := map[string]bool{}
	for _, ep := range app.Publication.Published(service) {
		out[ep.Instance] = true
	}
	return out
}

func TestEligibleInstanceWithheldUntilServiceThreshold(t *testing.T) {
	f := newServiceFixture(t, "svc", 2)
	f.healthy("a", "svc", "127.0.0.1:1", 1, f.base)
	if got := publishedFor(f.app, "svc"); len(got) != 0 {
		t.Fatalf("single eligible instance published below threshold: %+v", got)
	}
	if st := f.app.Publication.ServiceStatus("svc"); st.Healthy != 1 || st.MinHealthy != 2 || !st.BelowThreshold {
		t.Fatalf("unexpected status %+v", st)
	}
	ep, _, err := f.app.Publication.Apply(f.mustInstance("a"), f.mustDecision("a"), f.base.Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !ep.Eligible || ep.Published || ep.Reason != publisher.ReasonServiceThreshold {
		t.Fatalf("eligible instance must stay known and gated: %+v", ep)
	}
}

func TestReachingThresholdPublishesEligibleEndpointsTogether(t *testing.T) {
	f := newServiceFixture(t, "svc", 2)
	f.healthy("a", "svc", "127.0.0.1:1", 1, f.base)
	if got := publishedFor(f.app, "svc"); len(got) != 0 {
		t.Fatalf("published early: %+v", got)
	}
	f.healthy("b", "svc", "127.0.0.1:2", 1, f.base.Add(20*time.Second))
	got := publishedFor(f.app, "svc")
	if len(got) != 2 || !got["a"] || !got["b"] {
		t.Fatalf("both endpoints should publish together: %+v", got)
	}
	if st := f.app.Publication.ServiceStatus("svc"); st.Healthy != 2 || st.Published != 2 || st.BelowThreshold {
		t.Fatalf("unexpected status %+v", st)
	}
}

func TestDroppingBelowThresholdWithdrawsNewTrafficButKeepsExisting(t *testing.T) {
	f := newServiceFixture(t, "svc", 2)
	f.healthy("a", "svc", "127.0.0.1:1", 1, f.base)
	f.healthy("b", "svc", "127.0.0.1:2", 1, f.base.Add(20*time.Second))

	if _, err := f.app.OpenConnection("c1", "svc", f.base.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.app.OpenConnection("c2", "svc", f.base.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := f.app.Traffic.List(); len(got) != 2 || got[0].State != "open" || got[1].State != "open" {
		t.Fatalf("existing connections should open: %+v", got)
	}

	if _, err := f.app.Terminate(TerminateRequest{ID: "b", Generation: 1, At: f.base.Add(31 * time.Second), Grace: 5 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if got := publishedFor(f.app, "svc"); len(got) != 0 {
		t.Fatalf("endpoint a must be withheld when service drops below threshold: %+v", got)
	}
	if _, err := f.app.OpenConnection("c3", "svc", f.base.Add(32*time.Second)); err == nil {
		t.Fatal("new connection accepted below threshold")
	}

	// Connections keep the state they had when the service dropped below the
	// threshold. Only the terminating instance's connection drains; the other
	// instance's connection is untouched even though its endpoint is withheld.
	byID := map[string]traffic.Connection{}
	for _, c := range f.app.Traffic.List() {
		byID[c.ID] = c
	}
	if byID["c1"].State != "open" {
		t.Fatalf("connection on surviving instance changed state: %+v", byID["c1"])
	}
	if byID["c2"].State != "draining" || byID["c2"].Instance != "b" {
		t.Fatalf("connection on terminating instance must drain: %+v", byID["c2"])
	}
	if _, err := f.app.Advance(f.base.Add(36 * time.Second)); err != nil {
		t.Fatal(err)
	}
	byID = map[string]traffic.Connection{}
	for _, c := range f.app.Traffic.List() {
		byID[c.ID] = c
	}
	if byID["c2"].State != "closed" {
		t.Fatalf("draining connection should close on original grace: %+v", byID["c2"])
	}
	if byID["c1"].State != "open" {
		t.Fatalf("surviving connection must keep original state: %+v", byID["c1"])
	}
}

func TestGenerationSwapDoesNotFalselyCrossThreshold(t *testing.T) {
	f := newServiceFixture(t, "svc", 2)
	f.healthy("a", "svc", "127.0.0.1:1", 1, f.base)
	f.healthy("b", "svc", "127.0.0.1:2", 1, f.base.Add(20*time.Second))
	if got := publishedFor(f.app, "svc"); len(got) != 2 {
		t.Fatalf("expected two published endpoints: %+v", got)
	}

	// Both instances are exchanged for generation 2 in one batch, and both
	// generations are presented together. Only the current generation may be
	// counted, exactly once, so the healthy total must stay at two and nothing
	// may be withdrawn as if the service had dipped below its threshold.
	i1, d1 := f.mustInstance("a"), f.mustDecision("a")
	i2, d2 := f.mustInstance("b"), f.mustDecision("b")
	gen2 := func(i lifecycle.Instance, d qualification.Decision) (lifecycle.Instance, qualification.Decision) {
		i.Generation, d.Generation, d.Revision = 2, 2, d.Revision+1000
		return i, d
	}
	a2i, a2d := gen2(i1, d1)
	b2i, b2d := gen2(i2, d2)
	changes, err := f.app.Publication.ApplyBatch("svc", f.base.Add(40*time.Second), []publisher.Evaluation{
		{Instance: i1, Decision: d1},
		{Instance: a2i, Decision: a2d},
		{Instance: i2, Decision: d2},
		{Instance: b2i, Decision: b2d},
	})
	if err != nil {
		t.Fatal(err)
	}
	if st := f.app.Publication.ServiceStatus("svc"); st.Healthy != 2 || st.Published != 2 || st.BelowThreshold {
		t.Fatalf("generation swap counted old and new separately: %+v (changes %+v)", st, changes)
	}
	if got := publishedFor(f.app, "svc"); len(got) != 2 || !got["a"] || !got["b"] {
		t.Fatalf("generation swap changed publication: %+v", got)
	}
}

func TestGenerationSwapWithUnprobedNewInstance(t *testing.T) {
	f := newServiceFixture(t, "svc", 2)
	f.healthy("a", "svc", "127.0.0.1:1", 1, f.base)
	f.healthy("b", "svc", "127.0.0.1:2", 1, f.base.Add(20*time.Second))
	if got := publishedFor(f.app, "svc"); len(got) != 2 {
		t.Fatalf("expected two published endpoints: %+v", got)
	}

	// Replace a with generation 2. The old decision must not be reused for the
	// new generation, so a stops contributing; only the drop that genuinely
	// follows from the unprobed replacement takes the service below threshold.
	if _, err := f.app.Create(CreateRequest{ID: "a", Service: "svc", Address: "127.0.0.1:3", Generation: 2, At: f.base.Add(40 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	if got := publishedFor(f.app, "svc"); len(got) != 0 {
		t.Fatalf("service below threshold must publish nothing: %+v", got)
	}
	if got := f.app.Publication.Published("svc"); len(got) != 0 {
		t.Fatalf("stale endpoint still published: %+v", got)
	}

	// Once generation 2 qualifies, both current endpoints publish again.
	f.healthy("a", "svc", "127.0.0.1:1", 2, f.base.Add(41*time.Second))
	if got := publishedFor(f.app, "svc"); len(got) != 2 || !got["a"] || !got["b"] {
		t.Fatalf("recovered generation not published: %+v", got)
	}
}

func TestObservationCountsCurrentGenerationOnce(t *testing.T) {
	f := newServiceFixture(t, "svc", 2)
	f.healthy("a", "svc", "127.0.0.1:1", 1, f.base)
	f.healthy("b", "svc", "127.0.0.1:2", 1, f.base.Add(20*time.Second))

	// b appears twice in one batch: the still-current eligible generation 1
	// and its replacement generation 2, which is not healthy. Only the current
	// generation may be counted, and it does not contribute. Counting both
	// would falsely lift the service to two healthy instances and publish
	// against a stale endpoint.
	i1, d1 := f.mustInstance("b"), f.mustDecision("b")
	newer := i1
	newer.Generation = 2
	newer.Phase = lifecycle.PhasePending
	failed := d1
	failed.Generation = 2
	failed.Revision = 999
	failed.Eligible = false
	failed.Reason = qualification.ReasonReadinessFailed
	if _, err := f.app.Publication.ApplyBatch("svc", f.base.Add(40*time.Second), []publisher.Evaluation{
		{Instance: f.mustInstance("a"), Decision: f.mustDecision("a")},
		{Instance: i1, Decision: d1},
		{Instance: newer, Decision: failed},
	}); err != nil {
		t.Fatal(err)
	}
	if st := f.app.Publication.ServiceStatus("svc"); st.Healthy != 1 || st.Published != 0 || !st.BelowThreshold {
		t.Fatalf("stale generation inflated the healthy count: %+v", st)
	}
	if got := publishedFor(f.app, "svc"); len(got) != 0 {
		t.Fatalf("stale endpoint published: %+v", got)
	}
}

func TestReopenAfterThresholdRestoredUsesCommittedState(t *testing.T) {
	f := newServiceFixture(t, "svc", 2)
	f.healthy("a", "svc", "127.0.0.1:1", 1, f.base)
	f.healthy("b", "svc", "127.0.0.1:2", 1, f.base.Add(20*time.Second))
	if _, err := f.app.Terminate(TerminateRequest{ID: "b", Generation: 1, At: f.base.Add(31 * time.Second), Grace: 5 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if got := publishedFor(f.app, "svc"); len(got) != 0 {
		t.Fatalf("service should be below threshold: %+v", got)
	}
	if _, err := f.app.OpenConnection("c1", "svc", f.base.Add(32*time.Second)); err == nil {
		t.Fatal("connection accepted below threshold")
	}

	// A fresh instance reaching eligibility brings the count back to two.
	// a's committed eligible decision is reused; both endpoints publish and a
	// new connection is accepted against the committed state.
	f.healthy("c", "svc", "127.0.0.1:5", 1, f.base.Add(50*time.Second))
	if got := publishedFor(f.app, "svc"); len(got) != 2 || !got["a"] || !got["c"] {
		t.Fatalf("reopening did not publish committed endpoints: %+v", got)
	}
	if _, err := f.app.OpenConnection("c2", "svc", f.base.Add(60*time.Second)); err != nil {
		t.Fatal(err)
	}
}

func TestServiceThresholdSurvivesRestart(t *testing.T) {
	f := newServiceFixture(t, "svc", 2)
	f.healthy("a", "svc", "127.0.0.1:1", 1, f.base)
	f.healthy("b", "svc", "127.0.0.1:2", 1, f.base.Add(20*time.Second))
	if got := publishedFor(f.app, "svc"); len(got) != 2 {
		t.Fatalf("expected two published endpoints: %+v", got)
	}
	state := f.app.Snapshot(f.base.Add(30 * time.Second))
	restored, err := restoreApp(state)
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := restored.Publication.ServicePolicy("svc"); !ok || n != 2 {
		t.Fatalf("service policy not restored: %d %v", n, ok)
	}
	if got := publishedFor(restored, "svc"); len(got) != 2 {
		t.Fatalf("committed publication not restored: %+v", got)
	}
}

func restoreApp(state checkpoint.State) (*App, error) {
	a, err := New("")
	if err != nil {
		return nil, err
	}
	return a, a.restore(state)
}
