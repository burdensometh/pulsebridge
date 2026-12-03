package traffic

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"pulsebridge/lifecycle"
	"pulsebridge/publisher"
	"pulsebridge/qualification"
)

var base = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func applyDecision(t *testing.T, c *publisher.Catalog, id, service string, generation uint64, eligible bool, revision uint64) {
	t.Helper()
	i := lifecycle.Instance{ID: id, Service: service, Address: "127.0.0.1:1", Generation: generation, Phase: lifecycle.PhaseRunning}
	d := qualification.Decision{Instance: id, Generation: generation, Revision: revision, Eligible: eligible}
	if _, _, err := c.Apply(i, d, base); err != nil {
		t.Fatal(err)
	}
}

// referenceOpen is the naive sorted round-robin: copy every endpoint, filter
// to the published ones for the service, sort by ID, take cursor%len.
func referenceOpen(t *testing.T, c *publisher.Catalog, service string, cursor int) (publisher.Endpoint, bool) {
	t.Helper()
	valid := []publisher.Endpoint{}
	for _, e := range c.All() {
		if e.Published && e.Service == service {
			valid = append(valid, e)
		}
	}
	if len(valid) == 0 {
		return publisher.Endpoint{}, false
	}
	for i := 1; i < len(valid); i++ {
		if valid[i-1].ID >= valid[i].ID {
			t.Fatalf("reference set not sorted at %d", i)
		}
	}
	return valid[cursor%len(valid)], true
}

// TestOpenMatchesSortedRoundRobinReference drives a randomized sequence of
// publishes, withdrawals, generation bumps and opens, and asserts every
// accepted connection matches the naive filter+sort+mod reference exactly.
func TestOpenMatchesSortedRoundRobinReference(t *testing.T) {
	cat := publisher.NewCatalog()
	led := NewLedger()
	rng := rand.New(rand.NewSource(1))
	instances := []string{"a", "b", "c", "d"}
	generation := map[string]uint64{}
	for _, id := range instances {
		generation[id] = 1
	}
	refCursor := map[string]int{}
	var revision uint64
	opens := 0
	for step := 0; step < 800; step++ {
		switch rng.Intn(5) {
		case 0, 1: // publish or unpublish a random instance
			id := instances[rng.Intn(len(instances))]
			revision++
			applyDecision(t, cat, id, "svc", generation[id], rng.Intn(2) == 0, revision)
		case 2: // withdraw a random instance
			id := instances[rng.Intn(len(instances))]
			if _, _, err := cat.WithdrawInstance(id, generation[id], "terminating", base); err != nil {
				t.Fatal(err)
			}
		case 3: // bump a generation, landing published or not
			id := instances[rng.Intn(len(instances))]
			generation[id]++
			revision++
			applyDecision(t, cat, id, "svc", generation[id], rng.Intn(2) == 0, revision)
		case 4: // open and compare against the reference
			opens++
			want, wantOK := referenceOpen(t, cat, "svc", refCursor["svc"])
			conn, err := led.Open(fmt.Sprintf("c%d", opens), "svc", base, cat.Pick)
			if !wantOK {
				if err == nil {
					t.Fatalf("step %d: open accepted %s, reference has no endpoint", step, conn.Endpoint)
				}
				continue
			}
			if err != nil {
				t.Fatalf("step %d: open rejected, reference wants %s", step, want.ID)
			}
			if conn.Endpoint != want.ID || conn.Generation != want.Generation || conn.Instance != want.Instance {
				t.Fatalf("step %d: picked %+v, reference wants %+v", step, conn, want)
			}
			refCursor["svc"]++
		}
	}
	if opens == 0 {
		t.Fatal("scenario exercised no opens")
	}
}

// TestConcurrentOpensTakeDistinctRotationPositions hammers Open from many
// goroutines; every accepted open must consume its own rotation position, so
// with a fixed endpoint set the picks split exactly evenly.
func TestConcurrentOpensTakeDistinctRotationPositions(t *testing.T) {
	cat := publisher.NewCatalog()
	led := NewLedger()
	endpoints := []string{"a", "b", "c", "d"}
	for i, id := range endpoints {
		applyDecision(t, cat, id, "svc", 1, true, uint64(i+1))
	}
	const workers = 8
	const opensPerWorker = 50
	var wg sync.WaitGroup
	var mu sync.Mutex
	counts := map[string]int{}
	errs := make(chan error, workers*opensPerWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for k := 0; k < opensPerWorker; k++ {
				conn, err := led.Open(fmt.Sprintf("w%d-c%d", w, k), "svc", base, cat.Pick)
				if err != nil {
					errs <- err
					return
				}
				mu.Lock()
				counts[conn.Endpoint]++
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	total := workers * opensPerWorker
	if got := len(led.List()); got != total {
		t.Fatalf("accepted %d connections, want %d", got, total)
	}
	if len(counts) != len(endpoints) {
		t.Fatalf("picked %d distinct endpoints, want %d", len(counts), len(endpoints))
	}
	for id, n := range counts {
		if want := total / len(endpoints); n != want {
			t.Fatalf("endpoint %s picked %d times, want %d (shared rotation position?)", id, n, want)
		}
	}
}

// TestWithdrawnAndRepublishedEndpointsRotateFairly pins the exact pick
// sequence across a withdraw/republish cycle: a withdrawn endpoint is never
// selected again, and a republished endpoint re-enters at its sorted
// position without starving the others.
func TestWithdrawnAndRepublishedEndpointsRotateFairly(t *testing.T) {
	cat := publisher.NewCatalog()
	led := NewLedger()
	applyDecision(t, cat, "a", "svc", 1, true, 1)
	applyDecision(t, cat, "b", "svc", 1, true, 2)
	opens := 0
	open := func(n int) []string {
		t.Helper()
		out := []string{}
		for k := 0; k < n; k++ {
			opens++
			conn, err := led.Open(fmt.Sprintf("c%d", opens), "svc", base, cat.Pick)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, conn.Endpoint)
		}
		return out
	}
	got := open(2) // cursor 0,1 over [svc/a svc/b]
	if want := []string{"svc/a", "svc/b"}; !equalStrings(got, want) {
		t.Fatalf("initial picks = %v, want %v", got, want)
	}
	if _, _, err := cat.WithdrawInstance("a", 1, "terminating", base); err != nil {
		t.Fatal(err)
	}
	got = open(3) // cursor 2,3,4 over [svc/b]
	if want := []string{"svc/b", "svc/b", "svc/b"}; !equalStrings(got, want) {
		t.Fatalf("picks after withdraw = %v, want %v", got, want)
	}
	applyDecision(t, cat, "a", "svc", 1, true, 3)
	got = open(4) // cursor 5..8 over [svc/a svc/b]: strict alternation resumes
	if want := []string{"svc/b", "svc/a", "svc/b", "svc/a"}; !equalStrings(got, want) {
		t.Fatalf("picks after republish = %v, want %v", got, want)
	}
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
