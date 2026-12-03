package traffic

import (
	"errors"
	"testing"
	"time"

	"pulsebridge/publisher"
)

var baseTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func ep(id, service, instance string, gen uint64, max int) publisher.Endpoint {
	return publisher.Endpoint{ID: id, Service: service, Instance: instance, Generation: gen, Published: true, MaxConnections: max}
}

func TestCapacityLimitsRouteToEndpointsWithSlots(t *testing.T) {
	l := NewLedger()
	eps := []publisher.Endpoint{
		ep("svc/a", "svc", "a", 1, 1),
		ep("svc/b", "svc", "b", 1, 2),
	}
	c1, err := l.Open("c1", "svc", baseTime, eps)
	if err != nil {
		t.Fatal(err)
	}
	if c1.Instance != "a" {
		t.Fatalf("first connection routed to %s, want a", c1.Instance)
	}
	c2, err := l.Open("c2", "svc", baseTime.Add(time.Second), eps)
	if err != nil {
		t.Fatal(err)
	}
	if c2.Instance != "b" {
		t.Fatalf("second connection routed to %s, want b", c2.Instance)
	}
	// a is full: c3 must land on b even though round-robin would pick a.
	c3, err := l.Open("c3", "svc", baseTime.Add(2*time.Second), eps)
	if err != nil {
		t.Fatal(err)
	}
	if c3.Instance != "b" {
		t.Fatalf("full endpoint a selected; got %s", c3.Instance)
	}
	// Every endpoint is now full: new traffic is refused but endpoints stay visible.
	if _, err := l.Open("c4", "svc", baseTime.Add(3*time.Second), eps); !errors.Is(err, ErrNoEndpointCapacity) {
		t.Fatalf("want ErrNoEndpointCapacity, got %v", err)
	}
	caps := l.Capacities(eps)
	want := map[string]struct {
		live, avail, max int
	}{
		"svc/a": {1, 0, 1},
		"svc/b": {2, 0, 2},
	}
	for _, c := range caps {
		w := want[c.Endpoint]
		if c.Live != w.live || c.Available != w.avail || c.MaxConnections != w.max {
			t.Fatalf("capacity %s = live %d avail %d max %d, want %+v", c.Endpoint, c.Live, c.Available, c.MaxConnections, w)
		}
	}
	// Closing a connection frees the slot and routing resumes.
	if _, err := l.Close("c1", "done", baseTime.Add(4*time.Second)); err != nil {
		t.Fatal(err)
	}
	c4, err := l.Open("c4", "svc", baseTime.Add(5*time.Second), eps)
	if err != nil {
		t.Fatalf("slot not released after close: %v", err)
	}
	if c4.Instance != "a" {
		t.Fatalf("freed endpoint a not reused; got %s", c4.Instance)
	}
}

func TestDrainingConnectionsStillHoldSlots(t *testing.T) {
	l := NewLedger()
	eps := []publisher.Endpoint{ep("svc/a", "svc", "a", 1, 1)}
	if _, err := l.Open("c1", "svc", baseTime, eps); err != nil {
		t.Fatal(err)
	}
	if n := l.BeginDrain("a", 1, baseTime.Add(10*time.Second)); n != 1 {
		t.Fatalf("drained %d connections, want 1", n)
	}
	if _, err := l.Open("c2", "svc", baseTime.Add(time.Second), eps); !errors.Is(err, ErrNoEndpointCapacity) {
		t.Fatalf("draining connection released its slot early: %v", err)
	}
	// Expiry at the drain deadline closes the connection and frees the slot.
	expired := l.Expire(baseTime.Add(10 * time.Second))
	if len(expired) != 1 || expired[0].State != ConnClosed {
		t.Fatalf("unexpected expiry result: %+v", expired)
	}
	if _, err := l.Open("c2", "svc", baseTime.Add(11*time.Second), eps); err != nil {
		t.Fatalf("slot not released after drain expiry: %v", err)
	}
}

func TestRetryWithSameIDDoesNotConsumeAnotherSlot(t *testing.T) {
	l := NewLedger()
	eps := []publisher.Endpoint{ep("svc/a", "svc", "a", 1, 1)}
	first, err := l.Open("c1", "svc", baseTime, eps)
	if err != nil {
		t.Fatal(err)
	}
	attemptsBefore := len(l.Attempts())
	// A retried request (same id, including after the connection closed) is
	// idempotent: the same connection comes back with no new attempt or slot.
	retry, err := l.Open("c1", "svc", baseTime.Add(time.Second), eps)
	if err != nil {
		t.Fatal(err)
	}
	if retry != first {
		t.Fatalf("retry returned a different connection: %+v vs %+v", retry, first)
	}
	if len(l.Attempts()) != attemptsBefore {
		t.Fatal("retry recorded an additional attempt")
	}
	if caps := l.Capacities(eps); caps[0].Live != 1 {
		t.Fatalf("retry changed live count: %+v", caps[0])
	}
	if _, err := l.Close("c1", "done", baseTime.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	retryAfterClose, err := l.Open("c1", "svc", baseTime.Add(3*time.Second), eps)
	if err != nil {
		t.Fatal(err)
	}
	if retryAfterClose.ID != "c1" || retryAfterClose.State != ConnClosed {
		t.Fatalf("retry after close did not return the original connection: %+v", retryAfterClose)
	}
	if caps := l.Capacities(eps); caps[0].Live != 0 {
		t.Fatal("idempotent retry after close resurrected a slot")
	}
	// The same id cannot be replayed against a different service.
	if _, err := l.Open("c1", "other", baseTime.Add(4*time.Second), []publisher.Endpoint{ep("other/a", "other", "a", 1, 1)}); err == nil {
		t.Fatal("connection id reused for another service")
	}
}

func TestOldGenerationCloseCannotReleaseNewGenerationSlots(t *testing.T) {
	l := NewLedger()
	oldEPs := []publisher.Endpoint{ep("svc/a", "svc", "a", 1, 1)}
	if _, err := l.Open("old", "svc", baseTime, oldEPs); err != nil {
		t.Fatal(err)
	}
	l.BeginDrain("a", 1, baseTime.Add(30*time.Second))
	// Generation 2 takes over with its own independent slot pool.
	newEPs := []publisher.Endpoint{ep("svc/a", "svc", "a", 2, 1)}
	if _, err := l.Open("new", "svc", baseTime.Add(time.Second), newEPs); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Open("new2", "svc", baseTime.Add(2*time.Second), newEPs); !errors.Is(err, ErrNoEndpointCapacity) {
		t.Fatalf("new generation should be full, got %v", err)
	}
	// A late close from the old generation must not touch generation 2 slots.
	if _, err := l.Close("old", "late", baseTime.Add(3*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Open("new2", "svc", baseTime.Add(4*time.Second), newEPs); !errors.Is(err, ErrNoEndpointCapacity) {
		t.Fatal("old generation close released a new generation slot")
	}
	caps := l.Capacities(newEPs)
	if caps[0].Live != 1 || caps[0].Available != 0 {
		t.Fatalf("new generation capacity wrong after old close: %+v", caps[0])
	}
	// Closing the new generation connection releases its own pool.
	if _, err := l.Close("new", "done", baseTime.Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Open("new2", "svc", baseTime.Add(6*time.Second), newEPs); err != nil {
		t.Fatalf("new generation slot not released by its own close: %v", err)
	}
}

func TestUnlimitedEndpointsAcceptAllAndReportNegativeAvailable(t *testing.T) {
	l := NewLedger()
	eps := []publisher.Endpoint{ep("svc/a", "svc", "a", 1, 0)}
	for i := 0; i < 50; i++ {
		id := "c" + string(rune('a'+i))
		if _, err := l.Open(id, "svc", baseTime.Add(time.Duration(i)*time.Second), eps); err != nil {
			t.Fatalf("unlimited endpoint rejected connection %d: %v", i, err)
		}
	}
	caps := l.Capacities(eps)
	if caps[0].Live != 50 || caps[0].Available != -1 || caps[0].MaxConnections != 0 {
		t.Fatalf("unlimited capacity wrong: %+v", caps[0])
	}
}

func TestRestoreRecomputesCapacityFromLiveConnections(t *testing.T) {
	l := NewLedger()
	eps := []publisher.Endpoint{ep("svc/a", "svc", "a", 1, 3)}
	for _, id := range []string{"c1", "c2", "c3"} {
		if _, err := l.Open(id, "svc", baseTime, eps); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.Close("c3", "done", baseTime.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	exported := l.Export()
	restored := NewLedger()
	if err := restored.Restore(exported); err != nil {
		t.Fatal(err)
	}
	caps := restored.Capacities(eps)
	if caps[0].Live != 2 || caps[0].Available != 1 || caps[0].MaxConnections != 3 {
		t.Fatalf("restored capacity wrong: %+v", caps[0])
	}
	// Restored ledger still enforces the limit using the recomputed usage.
	if _, err := restored.Open("c4", "svc", baseTime.Add(2*time.Second), eps); err != nil {
		t.Fatal(err)
	}
	if _, err := restored.Open("c5", "svc", baseTime.Add(3*time.Second), eps); !errors.Is(err, ErrNoEndpointCapacity) {
		t.Fatalf("restored ledger did not enforce limit, got %v", err)
	}
	// An idempotent replay after restore still owns no extra slot.
	replay, err := restored.Open("c1", "svc", baseTime.Add(4*time.Second), eps)
	if err != nil || replay.ID != "c1" {
		t.Fatalf("replay after restore broken: %+v err=%v", replay, err)
	}
	if caps := restored.Capacities(eps); caps[0].Live != 3 {
		t.Fatalf("replay after restore consumed a slot: %+v", caps[0])
	}
}

func TestOpenRecordsRejectedAttempts(t *testing.T) {
	l := NewLedger()
	eps := []publisher.Endpoint{ep("svc/a", "svc", "a", 1, 1)}
	if _, err := l.Open("c1", "svc", baseTime, eps); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Open("c2", "svc", baseTime.Add(time.Second), eps); !errors.Is(err, ErrNoEndpointCapacity) {
		t.Fatal(err)
	}
	attempts := l.Attempts()
	last := attempts[len(attempts)-1]
	if last.Accepted || last.Reason != ErrNoEndpointCapacity.Error() {
		t.Fatalf("rejection attempt not recorded correctly: %+v", last)
	}
}
