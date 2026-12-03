package publisher

import (
	"testing"
	"time"

	"pulsebridge/lifecycle"
	"pulsebridge/qualification"
)

var base = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func apply(t *testing.T, c *Catalog, id, service string, generation uint64, eligible bool, revision uint64) Endpoint {
	t.Helper()
	i := lifecycle.Instance{ID: id, Service: service, Address: "127.0.0.1:1", Generation: generation, Phase: lifecycle.PhaseRunning}
	d := qualification.Decision{Instance: id, Generation: generation, Revision: revision, Eligible: eligible}
	ep, _, err := c.Apply(i, d, base)
	if err != nil {
		t.Fatal(err)
	}
	return ep
}

func pickSeq(c *Catalog, service string, cursor, n int) []string {
	out := []string{}
	for k := 0; k < n; k++ {
		ep, ok := c.Pick(service, cursor+k)
		if !ok {
			out = append(out, "<none>")
			continue
		}
		out = append(out, ep.ID)
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestPickRotatesOnlyPublishedEndpoints(t *testing.T) {
	c := NewCatalog()
	apply(t, c, "b", "svc", 1, true, 1)
	apply(t, c, "a", "svc", 1, true, 2)
	apply(t, c, "x", "other", 1, true, 3)
	want := []string{"svc/a", "svc/b", "svc/a", "svc/b"}
	if got := pickSeq(c, "svc", 0, 4); !equalStrings(got, want) {
		t.Fatalf("rotation = %v, want %v", got, want)
	}
	if got := pickSeq(c, "other", 0, 2); !equalStrings(got, []string{"other/x", "other/x"}) {
		t.Fatalf("other service rotation = %v", got)
	}
	// Unpublish a: only b remains selectable, cursor positions are unaffected.
	apply(t, c, "a", "svc", 1, false, 4)
	if got := pickSeq(c, "svc", 4, 2); !equalStrings(got, []string{"svc/b", "svc/b"}) {
		t.Fatalf("after unpublish = %v", got)
	}
	// Withdraw b: nothing selectable.
	if _, _, err := c.WithdrawInstance("b", 1, "terminating", base); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.Pick("svc", 5); ok {
		t.Fatal("withdrawn endpoint still selectable")
	}
	// Republish a: it re-enters alone, then b re-enters in sorted order.
	apply(t, c, "a", "svc", 1, true, 5)
	apply(t, c, "b", "svc", 1, true, 6)
	if got := pickSeq(c, "svc", 5, 4); !equalStrings(got, []string{"svc/b", "svc/a", "svc/b", "svc/a"}) {
		t.Fatalf("after republish = %v", got)
	}
}

func TestPickTracksGenerationReplacement(t *testing.T) {
	c := NewCatalog()
	apply(t, c, "a", "svc", 1, true, 1)
	// A newer generation decision replaces the endpoint; until it becomes
	// eligible nothing may be selected for the service.
	apply(t, c, "a", "svc", 2, false, 2)
	if _, ok := c.Pick("svc", 0); ok {
		t.Fatal("superseded generation still selectable")
	}
	ep := apply(t, c, "a", "svc", 2, true, 3)
	got, ok := c.Pick("svc", 0)
	if !ok || got.ID != ep.ID || got.Generation != 2 {
		t.Fatalf("pick = %+v ok=%v, want generation 2 endpoint", got, ok)
	}
}

func TestPickSurvivesRestore(t *testing.T) {
	c := NewCatalog()
	apply(t, c, "a", "svc", 1, true, 1)
	apply(t, c, "b", "svc", 1, true, 2)
	apply(t, c, "c", "svc", 1, false, 3)
	r := NewCatalog()
	if err := r.Restore(c.Export()); err != nil {
		t.Fatal(err)
	}
	want := pickSeq(c, "svc", 3, 4)
	if got := pickSeq(r, "svc", 3, 4); !equalStrings(got, want) {
		t.Fatalf("restored rotation = %v, want %v", got, want)
	}
	// Mutations after restore keep the rotation set consistent.
	apply(t, r, "b", "svc", 1, false, 4)
	if got := pickSeq(r, "svc", 7, 2); !equalStrings(got, []string{"svc/a", "svc/a"}) {
		t.Fatalf("post-restore withdraw = %v", got)
	}
}

func TestApplyNoopKeepsRotation(t *testing.T) {
	c := NewCatalog()
	apply(t, c, "a", "svc", 1, true, 1)
	ep := apply(t, c, "a", "svc", 1, true, 1) // identical decision: no-op
	if got := pickSeq(c, "svc", 0, 2); !equalStrings(got, []string{"svc/a", "svc/a"}) {
		t.Fatalf("rotation after no-op apply = %v", got)
	}
	if ep.ID != "svc/a" {
		t.Fatalf("unexpected endpoint %s", ep.ID)
	}
	if n := len(c.Export().Endpoints); n != 1 {
		t.Fatalf("export has %d endpoints, want 1", n)
	}
}
