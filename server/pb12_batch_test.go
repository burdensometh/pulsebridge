package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"pulsebridge/batch"
	"pulsebridge/checkpoint"
	"pulsebridge/probe"
)

var pb12Base = time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)

func pb12App(t *testing.T, statePath string) *App {
	t.Helper()
	var (
		a   *App
		err error
	)
	if statePath == "" {
		a, err = New("")
	} else {
		a, err = LoadOrNew(statePath)
	}
	if err != nil {
		t.Fatalf("create app: %v", err)
	}
	return a
}

func pb12Create(t *testing.T, a *App, id, service string, gen uint64, at time.Time) {
	t.Helper()
	if _, err := a.Create(CreateRequest{ID: id, Service: service, Address: "127.0.0.1:19000", Generation: gen, At: at}); err != nil {
		t.Fatalf("create instance %s: %v", id, err)
	}
}

func pb12Obs(id string, gen uint64, kind probe.Kind, seq uint64, at time.Time, success bool) probe.Observation {
	return probe.Observation{
		Instance: id, Generation: gen, Kind: kind, Sequence: seq,
		StartedAt: at, FinishedAt: at.Add(100 * time.Millisecond), Success: success,
	}
}

// pb12ReadyObservations is the full threshold set that makes a default-policy
// instance eligible: two startup, two readiness, one liveness.
func pb12ReadyObservations(id string, gen uint64, base time.Time) []probe.Observation {
	return []probe.Observation{
		pb12Obs(id, gen, probe.Startup, 1, base.Add(1*time.Second), true),
		pb12Obs(id, gen, probe.Startup, 2, base.Add(2*time.Second), true),
		pb12Obs(id, gen, probe.Readiness, 1, base.Add(3*time.Second), true),
		pb12Obs(id, gen, probe.Readiness, 2, base.Add(4*time.Second), true),
		pb12Obs(id, gen, probe.Liveness, 1, base.Add(5*time.Second), true),
	}
}

func pb12PostJSON(t *testing.T, h http.Handler, path string, body any, headers map[string]string) (int, map[string]any, string) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return pb12PostRaw(t, h, path, raw, headers)
}

func pb12PostRaw(t *testing.T, h http.Handler, path string, raw []byte, headers map[string]string) (int, map[string]any, string) {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var decoded map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &decoded)
	return w.Code, decoded, w.Body.String()
}

func pb12InstanceResult(t *testing.T, resp BatchResponse, id string) BatchInstanceResult {
	t.Helper()
	for _, ir := range resp.Instances {
		if ir.Instance == id {
			return ir
		}
	}
	t.Fatalf("no result for instance %q in %+v", id, resp.Instances)
	return BatchInstanceResult{}
}

func pb12Marshal(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// Requirement: a batch commits per instance atomically; all observations of a
// successful group take effect and the instance becomes published.
func TestPB12BatchCommitsPerInstanceAndPublishes(t *testing.T) {
	a := pb12App(t, "")
	pb12Create(t, a, "a", "svc", 1, pb12Base)
	pb12Create(t, a, "b", "svc", 1, pb12Base)

	obs := append(pb12ReadyObservations("a", 1, pb12Base),
		pb12Obs("b", 1, probe.Startup, 1, pb12Base.Add(1*time.Second), true),
		pb12Obs("b", 1, probe.Startup, 2, pb12Base.Add(2*time.Second), true),
	)
	resp, err := a.Batch(BatchRequest{Token: "batch-happy", Observations: obs})
	if err != nil {
		t.Fatalf("Batch: %v", err)
	}
	if resp.Outcome != BatchOutcomeCommitted || resp.Committed != 2 || resp.Failed != 0 || resp.Total != 7 {
		t.Fatalf("unexpected response: %+v", resp)
	}
	if len(resp.Instances) != 2 || len(resp.Results) != 7 {
		t.Fatalf("result arrays wrong size: instances=%d results=%d", len(resp.Instances), len(resp.Results))
	}
	for i, item := range resp.Results {
		if !item.Committed || item.StatusCode != http.StatusOK {
			t.Fatalf("item %d not committed: %+v", i, item)
		}
	}
	ira := pb12InstanceResult(t, resp, "a")
	if !ira.Committed || ira.Decision == nil || !ira.Decision.Eligible || ira.Decision.Reason != "eligible" {
		t.Fatalf("instance a not eligible: %+v", ira)
	}
	irb := pb12InstanceResult(t, resp, "b")
	if !irb.Committed || irb.Decision == nil || irb.Decision.Eligible {
		t.Fatalf("instance b should commit but stay ineligible: %+v", irb)
	}
	published := a.Publication.Published("svc")
	if len(published) != 1 || published[0].Instance != "a" {
		t.Fatalf("published endpoints = %+v", published)
	}
	stA, ok := a.Probes.State("a")
	if !ok || stA.Conditions[probe.Readiness].LastSequence != 2 || !stA.Conditions[probe.Liveness].Healthy {
		t.Fatalf("probe state for a wrong: %+v ok=%v", stA.Conditions, ok)
	}
	if a.Batches.Len() != 1 {
		t.Fatalf("token store len = %d", a.Batches.Len())
	}
}

// Requirement: repeating a token returns the original result; the replay does
// not advance any counters or sequence fences.
func TestPB12BatchTokenReplayReturnsOriginalResult(t *testing.T) {
	a := pb12App(t, "")
	pb12Create(t, a, "a", "svc", 1, pb12Base)
	req := BatchRequest{Token: "tok-replay", Observations: pb12ReadyObservations("a", 1, pb12Base)}

	first, err := a.Batch(req)
	if err != nil {
		t.Fatal(err)
	}
	qualNext := a.Qualification.Export().Next
	pubChanges := len(a.Publication.Export().Changes)
	probeExport := pb12Marshal(t, a.Probes.Export())

	second, err := a.Batch(req)
	if err != nil {
		t.Fatal(err)
	}
	if pb12Marshal(t, first) != pb12Marshal(t, second) {
		t.Fatalf("replay response differs:\nfirst=%s\nsecond=%s", pb12Marshal(t, first), pb12Marshal(t, second))
	}
	if got := a.Qualification.Export().Next; got != qualNext {
		t.Fatalf("replay advanced qualification next: %d -> %d", qualNext, got)
	}
	if got := len(a.Publication.Export().Changes); got != pubChanges {
		t.Fatalf("replay appended publication changes: %d -> %d", pubChanges, got)
	}
	if got := pb12Marshal(t, a.Probes.Export()); got != probeExport {
		t.Fatal("replay mutated probe state")
	}

	// HTTP-level replay: status code and body are identical. Use a fresh app
	// so the batch has not already been processed through the App API.
	hApp := pb12App(t, "")
	pb12Create(t, hApp, "a", "svc", 1, pb12Base)
	h := NewHTTP(hApp)
	httpBody := map[string]any{"token": "http-replay", "observations": pb12ReadyObservations("a", 1, pb12Base)}
	code1, _, raw1 := pb12PostJSON(t, h, "/v1/observations/batch", httpBody, nil)
	code2, _, raw2 := pb12PostJSON(t, h, "/v1/observations/batch", httpBody, nil)
	if code1 != http.StatusOK || code2 != http.StatusOK {
		t.Fatalf("codes: %d %d bodies: %s | %s", code1, code2, raw1, raw2)
	}
	if raw1 != raw2 {
		t.Fatalf("HTTP replay body differs:\n%s\n%s", raw1, raw2)
	}
	var resp map[string]any
	if err := json.Unmarshal([]byte(raw1), &resp); err != nil {
		t.Fatal(err)
	}
	if resp["token"] != "http-replay" || resp["outcome"] != "committed" {
		t.Fatalf("unexpected replay response: %s", raw1)
	}
}

// Requirement: one instance failing must not roll back or block another
// instance; the failed group is atomic and does not consume its sequence
// numbers, so a corrected retry with the same sequences is accepted.
func TestPB12BatchFailureIsolationAtomicRollbackAndSequence(t *testing.T) {
	a := pb12App(t, "")
	pb12Create(t, a, "a", "svc", 1, pb12Base)
	pb12Create(t, a, "b", "svc", 1, pb12Base)

	// Group a contains a duplicate in-group sequence (seq 1 twice) and must
	// reject as a unit. Group b is a valid startup pair and must commit.
	batch := BatchRequest{Token: "partial-1", Observations: []probe.Observation{
		pb12Obs("a", 1, probe.Startup, 1, pb12Base.Add(1*time.Second), true),
		pb12Obs("a", 1, probe.Startup, 1, pb12Base.Add(2*time.Second), true),
		pb12Obs("b", 1, probe.Startup, 1, pb12Base.Add(1*time.Second), true),
		pb12Obs("b", 1, probe.Startup, 2, pb12Base.Add(2*time.Second), true),
	}}
	resp, err := a.Batch(batch)
	if err != nil {
		t.Fatalf("batch should process with per-instance failures, got error: %v", err)
	}
	if resp.Outcome != BatchOutcomePartial || resp.Committed != 1 || resp.Failed != 1 {
		t.Fatalf("expected partial 1/1, got %+v", resp)
	}
	ira := pb12InstanceResult(t, resp, "a")
	if ira.Committed || ira.StatusCode != http.StatusConflict || !strings.Contains(ira.Error, "out-of-order") {
		t.Fatalf("a should fail with 409 out-of-order: %+v", ira)
	}
	irb := pb12InstanceResult(t, resp, "b")
	if !irb.Committed || irb.StatusCode != http.StatusOK {
		t.Fatalf("b should commit: %+v", irb)
	}
	// The failing observation (global index 1) carries the error; every item
	// of the rejected group is marked not committed.
	if resp.Results[0].Committed || resp.Results[1].Committed {
		t.Fatal("items of failed group must not be committed")
	}
	if resp.Results[1].StatusCode != 409 || resp.Results[1].Error == "" {
		t.Fatalf("failing item should carry 409 error: %+v", resp.Results[1])
	}
	if !resp.Results[2].Committed || !resp.Results[3].Committed {
		t.Fatal("items of successful group must be committed")
	}

	// Atomic rollback: a's sequence fence must be untouched.
	stA, _ := a.Probes.State("a")
	condA := stA.Conditions[probe.Startup]
	if condA.Known || condA.LastSequence != 0 || condA.ConsecutiveSuccess != 0 {
		t.Fatalf("failed group consumed a's sequence state: %+v", condA)
	}
	stB, _ := a.Probes.State("b")
	condB := stB.Conditions[probe.Startup]
	if !condB.Healthy || condB.LastSequence != 2 || condB.ConsecutiveSuccess != 2 {
		t.Fatalf("b sequence state wrong: %+v", condB)
	}
	if len(a.Publication.Published("svc")) != 0 {
		t.Fatal("no instance should be published after this partial batch")
	}

	// Corrected retry for a reuses sequences 1..5: the failed batch never
	// consumed them.
	retry := BatchRequest{Token: "partial-retry-a", Observations: pb12ReadyObservations("a", 1, pb12Base.Add(10*time.Second))}
	resp2, err := a.Batch(retry)
	if err != nil {
		t.Fatalf("retry batch: %v", err)
	}
	ira2 := pb12InstanceResult(t, resp2, "a")
	if !ira2.Committed || ira2.Decision == nil || !ira2.Decision.Eligible {
		t.Fatalf("corrected retry should commit and make a eligible: %+v", ira2)
	}
	if published := a.Publication.Published("svc"); len(published) != 1 || published[0].Instance != "a" {
		t.Fatalf("expected only a published, got %+v", published)
	}
}

// A stale-generation group fails with 409 without affecting a fresh instance.
func TestPB12BatchStaleGenerationIsolation(t *testing.T) {
	a := pb12App(t, "")
	pb12Create(t, a, "a", "svc", 1, pb12Base)
	pb12Create(t, a, "b", "svc", 1, pb12Base)
	// Roll a forward to generation 2 (simulating the new agent's instance).
	pb12Create(t, a, "a", "svc", 2, pb12Base.Add(20*time.Second))

	resp, err := a.Batch(BatchRequest{Token: "stale-isolation", Observations: []probe.Observation{
		pb12Obs("a", 1, probe.Readiness, 99, pb12Base.Add(21*time.Second), true),
		pb12Obs("b", 1, probe.Startup, 1, pb12Base.Add(21*time.Second), true),
		pb12Obs("b", 1, probe.Startup, 2, pb12Base.Add(22*time.Second), true),
	}})
	if err != nil {
		t.Fatal(err)
	}
	ira := pb12InstanceResult(t, resp, "a")
	if ira.Committed || ira.StatusCode != 409 || !strings.Contains(ira.Error, "stale") {
		t.Fatalf("old-generation group should be 409 stale: %+v", ira)
	}
	irb := pb12InstanceResult(t, resp, "b")
	if !irb.Committed {
		t.Fatalf("b must commit despite a's failure: %+v", irb)
	}
	stA, _ := a.Probes.State("a")
	if stA.Generation != 2 || stA.Conditions[probe.Readiness].LastSequence != 0 {
		t.Fatalf("generation-2 state must be untouched: gen=%d cond=%+v", stA.Generation, stA.Conditions[probe.Readiness])
	}
}

// Requirement: token deduplication and the original result survive a process
// restart because token records are checkpointed.
func TestPB12BatchTokenDedupSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	a1 := pb12App(t, path)
	pb12Create(t, a1, "a", "svc", 1, pb12Base)
	req := BatchRequest{Token: "restart-tok", Observations: pb12ReadyObservations("a", 1, pb12Base)}
	first, err := a1.Batch(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("checkpoint not written: %v", err)
	}
	if !strings.Contains(string(raw), "restart-tok") {
		t.Fatal("checkpoint does not contain batch token record")
	}
	qualNext1 := a1.Qualification.Export().Next

	// Simulate restart: reload the checkpoint into a fresh App.
	a2 := pb12App(t, path)
	if a2.Batches.Len() != 1 {
		t.Fatalf("token store after restart len = %d, want 1", a2.Batches.Len())
	}
	second, err := a2.Batch(req)
	if err != nil {
		t.Fatalf("replay after restart: %v", err)
	}
	if pb12Marshal(t, first) != pb12Marshal(t, second) {
		t.Fatalf("post-restart replay differs:\nfirst=%s\nsecond=%s", pb12Marshal(t, first), pb12Marshal(t, second))
	}
	if got := a2.Qualification.Export().Next; got != qualNext1 {
		t.Fatalf("post-restart replay created revisions: %d want %d", got, qualNext1)
	}

	// HTTP replay against the restarted app returns the original outcome.
	h := NewHTTP(a2)
	code, decoded, body := pb12PostJSON(t, h, "/v1/observations/batch", map[string]any{
		"token": "restart-tok", "observations": req.Observations,
	}, nil)
	if code != http.StatusOK {
		t.Fatalf("post-restart HTTP replay code %d: %s", code, body)
	}
	if decoded["outcome"] != BatchOutcomeCommitted {
		t.Fatalf("post-restart replay outcome = %v", decoded["outcome"])
	}
}

// A partial-failure result is also replayed verbatim after restart.
func TestPB12BatchPartialResultReplayedAfterRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	req := BatchRequest{Token: "partial-restart", Observations: []probe.Observation{
		pb12Obs("a", 1, probe.Startup, 1, pb12Base.Add(1*time.Second), true),
		pb12Obs("a", 1, probe.Startup, 1, pb12Base.Add(2*time.Second), true),
		pb12Obs("b", 1, probe.Startup, 1, pb12Base.Add(1*time.Second), true),
		pb12Obs("b", 1, probe.Startup, 2, pb12Base.Add(2*time.Second), true),
	}}
	a1 := pb12App(t, path)
	pb12Create(t, a1, "a", "svc", 1, pb12Base)
	pb12Create(t, a1, "b", "svc", 1, pb12Base)
	first, err := a1.Batch(req)
	if err != nil {
		t.Fatal(err)
	}
	if first.Outcome != BatchOutcomePartial {
		t.Fatalf("setup outcome = %s", first.Outcome)
	}

	a2 := pb12App(t, path)
	second, err := a2.Batch(req)
	if err != nil {
		t.Fatal(err)
	}
	if pb12Marshal(t, first) != pb12Marshal(t, second) {
		t.Fatalf("partial replay after restart differs:\n%s\n%s", pb12Marshal(t, first), pb12Marshal(t, second))
	}
	h := NewHTTP(a2)
	code, _, body := pb12PostJSON(t, h, "/v1/observations/batch", req, nil)
	if code != 200 || !strings.Contains(body, "out-of-order") {
		t.Fatalf("HTTP partial replay wrong: code=%d body=%s", code, body)
	}
}

// All supported wire paths and field aliases converge on the same contract.
func TestPB12BatchHTTPPathsAndAliases(t *testing.T) {
	a := pb12App(t, "")
	pb12Create(t, a, "a", "svc", 1, pb12Base)
	h := NewHTTP(a)

	cases := []struct {
		name    string
		path    string
		body    string
		headers map[string]string
		token   string
	}{
		{
			name:  "canonical path and fields",
			path:  "/v1/observations/batch",
			body:  `{"token":"t-canonical","observations":[{"instance":"a","generation":1,"kind":"startup","sequence":1,"started_at":"2026-11-30T08:00:01Z","finished_at":"2026-11-30T08:00:01.1Z","success":true}]}`,
			token: "t-canonical",
		},
		{
			name:  "observation-batches alias with batch_token/items",
			path:  "/v1/observation-batches",
			body:  `{"batch_token":"t-alias-batch","items":[{"instance":"a","generation":1,"kind":"startup","sequence":2,"started_at":"2026-11-30T08:00:02Z","finished_at":"2026-11-30T08:00:02.1Z","success":true}]}`,
			token: "t-alias-batch",
		},
		{
			name:  "batches alias with idempotency_key/entries",
			path:  "/v1/batches",
			body:  `{"idempotency_key":"t-alias-idem","entries":[{"instance":"a","generation":1,"kind":"startup","sequence":3,"started_at":"2026-11-30T08:00:03Z","finished_at":"2026-11-30T08:00:03.1Z","success":true}]}`,
			token: "t-alias-idem",
		},
		{
			name:  "batch envelope on legacy observations path",
			path:  "/v1/observations",
			body:  `{"token":"t-legacy-path","observations":[{"instance":"a","generation":1,"kind":"startup","sequence":4,"started_at":"2026-11-30T08:00:04Z","finished_at":"2026-11-30T08:00:04.1Z","success":true}]}`,
			token: "t-legacy-path",
		},
		{
			name:  "camel aliases batchToken/obs",
			path:  "/v1/observations/batch",
			body:  `{"batchToken":"t-camel","obs":[{"instance":"a","generation":1,"kind":"startup","sequence":5,"started_at":"2026-11-30T08:00:05Z","finished_at":"2026-11-30T08:00:05.1Z","success":true}]}`,
			token: "t-camel",
		},
		{
			name:    "token from Idempotency-Key header",
			path:    "/v1/observations/batch",
			body:    `{"observations":[{"instance":"a","generation":1,"kind":"startup","sequence":6,"started_at":"2026-11-30T08:00:06Z","finished_at":"2026-11-30T08:00:06.1Z","success":true}]}`,
			headers: map[string]string{"Idempotency-Key": "t-header"},
			token:   "t-header",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, decoded, body := pb12PostRaw(t, h, tc.path, []byte(tc.body), tc.headers)
			if code != http.StatusOK {
				t.Fatalf("code=%d body=%s", code, body)
			}
			if decoded["token"] != tc.token || decoded["batch_token"] != tc.token {
				t.Fatalf("token echo wrong: token=%v batch_token=%v body=%s", decoded["token"], decoded["batch_token"], body)
			}
			if decoded["outcome"] != BatchOutcomeCommitted {
				t.Fatalf("outcome=%v body=%s", decoded["outcome"], body)
			}
			if _, ok := decoded["instances"]; !ok {
				t.Fatalf("missing instances array: %s", body)
			}
		})
	}

	// Header-token replay is byte-identical and deduped.
	hdrBody := []byte(`{"observations":[{"instance":"a","generation":1,"kind":"startup","sequence":7,"started_at":"2026-11-30T08:00:07Z","finished_at":"2026-11-30T08:00:07.1Z","success":true}]}`)
	hdr := map[string]string{"Idempotency-Key": "t-header-replay"}
	c1, _, b1 := pb12PostRaw(t, h, "/v1/observations/batch", hdrBody, hdr)
	c2, _, b2 := pb12PostRaw(t, h, "/v1/observations/batch", hdrBody, hdr)
	if c1 != 200 || c2 != 200 || b1 != b2 {
		t.Fatalf("header replay failed codes=%d/%d bodies equal=%v", c1, c2, b1 == b2)
	}
}

// Request-level validation and token-conflict semantics.
func TestPB12BatchValidationAndConflict(t *testing.T) {
	a := pb12App(t, "")
	pb12Create(t, a, "a", "svc", 1, pb12Base)
	h := NewHTTP(a)
	obs := pb12Obs("a", 1, probe.Startup, 1, pb12Base.Add(1*time.Second), true)

	if code, _, body := pb12PostJSON(t, h, "/v1/observations/batch", map[string]any{
		"observations": []probe.Observation{obs},
	}, nil); code != http.StatusBadRequest || !strings.Contains(body, "token") {
		t.Fatalf("missing token: code=%d body=%s", code, body)
	}
	if code, _, body := pb12PostJSON(t, h, "/v1/observations/batch", map[string]any{
		"token": "t-empty", "observations": []probe.Observation{},
	}, nil); code != http.StatusBadRequest || !strings.Contains(body, "observation") {
		t.Fatalf("empty observations: code=%d body=%s", code, body)
	}
	if code, _, body := pb12PostRaw(t, h, "/v1/observations/batch", []byte(`{not-json`), nil); code != http.StatusBadRequest {
		t.Fatalf("malformed json: code=%d body=%s", code, body)
	}

	first := BatchRequest{Token: "t-conflict", Observations: []probe.Observation{obs}}
	r1, err := a.Batch(first)
	if err != nil {
		t.Fatal(err)
	}
	// Same token, different payload -> 409 conflict, original untouched.
	different := BatchRequest{Token: "t-conflict", Observations: []probe.Observation{
		pb12Obs("a", 1, probe.Startup, 2, pb12Base.Add(2*time.Second), true),
	}}
	if _, err := a.Batch(different); err == nil {
		t.Fatal("expected token/payload conflict error")
	} else {
		var se *StatusError
		if !errors.As(err, &se) || se.Code != http.StatusConflict {
			t.Fatalf("expected 409 StatusError, got %v", err)
		}
	}
	// Original payload still replays the original result.
	rAgain, err := a.Batch(first)
	if err != nil {
		t.Fatal(err)
	}
	if pb12Marshal(t, r1) != pb12Marshal(t, rAgain) {
		t.Fatal("conflict attempt changed the original token result")
	}
	// HTTP-level conflict status.
	code, _, body := pb12PostJSON(t, h, "/v1/observations/batch", different, nil)
	if code != http.StatusConflict || !strings.Contains(body, "different request payload") {
		t.Fatalf("HTTP conflict: code=%d body=%s", code, body)
	}
}

// The legacy single-observation endpoint keeps its exact response fields and
// status codes.
func TestPB12LegacyObservationContractUnchanged(t *testing.T) {
	a := pb12App(t, "")
	pb12Create(t, a, "a", "svc", 1, pb12Base)
	h := NewHTTP(a)

	legacyBody := map[string]any{
		"instance": "a", "generation": 1, "kind": "startup", "sequence": 1,
		"started_at": "2026-11-30T08:00:01Z", "finished_at": "2026-11-30T08:00:01.1Z", "success": true,
	}
	code, decoded, body := pb12PostJSON(t, h, "/v1/observations", legacyBody, nil)
	if code != http.StatusOK {
		t.Fatalf("legacy post code=%d body=%s", code, body)
	}
	wantKeys := map[string]bool{
		"instance": true, "generation": true, "revision": true, "eligible": true,
		"reason": true, "evaluated_at": true, "probe_sequence": true, "event_ordinal": true,
	}
	if len(decoded) != len(wantKeys) {
		t.Fatalf("legacy response fields changed: %v (body=%s)", decoded, body)
	}
	for k := range decoded {
		if !wantKeys[k] {
			t.Fatalf("unexpected legacy response field %q in %s", k, body)
		}
	}
	if decoded["instance"] != "a" || decoded["generation"].(float64) != 1 || decoded["eligible"] != false {
		t.Fatalf("unexpected decision: %v", decoded)
	}
	if decoded["reason"] != "startup_pending" {
		t.Fatalf("reason = %v", decoded["reason"])
	}

	// Stale generation keeps the legacy 409 + error envelope.
	stale := map[string]any{
		"instance": "a", "generation": 9, "kind": "startup", "sequence": 99,
		"started_at": "2026-11-30T08:00:02Z", "finished_at": "2026-11-30T08:00:02.1Z", "success": true,
	}
	code, decoded, body = pb12PostJSON(t, h, "/v1/observations", stale, nil)
	if code != http.StatusConflict {
		t.Fatalf("stale code=%d body=%s", code, body)
	}
	if decoded["status"] != "409" || decoded["error"] == nil {
		t.Fatalf("legacy error envelope changed: %v", decoded)
	}

	// Out-of-order sequence also stays 409.
	dup := map[string]any{
		"instance": "a", "generation": 1, "kind": "startup", "sequence": 1,
		"started_at": "2026-11-30T08:00:03Z", "finished_at": "2026-11-30T08:00:03.1Z", "success": true,
	}
	if code, _, body := pb12PostJSON(t, h, "/v1/observations", dup, nil); code != http.StatusConflict {
		t.Fatalf("out-of-order code=%d body=%s", code, body)
	}

	// Strict unknown-field rejection and malformed JSON remain 400.
	if code, _, _ := pb12PostRaw(t, h, "/v1/observations",
		[]byte(`{"instance":"a","generation":1,"kind":"startup","sequence":2,"started_at":"2026-11-30T08:00:04Z","finished_at":"2026-11-30T08:00:04.1Z","success":true,"bogus":1}`), nil); code != http.StatusBadRequest {
		t.Fatalf("unknown field should be 400, got %d", code)
	}
	if code, _, _ := pb12PostRaw(t, h, "/v1/observations", []byte(`{bad`), nil); code != http.StatusBadRequest {
		t.Fatalf("malformed should be 400, got %d", code)
	}
	if code, _, _ := pb12PostRaw(t, h, "/v1/observations", []byte(`{}`), nil); code != http.StatusUnprocessableEntity {
		t.Fatalf("empty observation should be 422 via App validation, got %d", code)
	}

	// GET on the observations resource is still 405.
	r := httptest.NewRequest(http.MethodGet, "/v1/observations", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /v1/observations code = %d", w.Code)
	}
}

// Batch processing also works when the checkpoint was produced by the legacy
// v1 writer and migrated in memory, and the token then survives a reload.
func TestPB12BatchAfterLegacyV1MigrationAndRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "legacy.json")
	at := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)
	legacy := checkpoint.LegacyV1{
		Version: 1, SavedAt: at,
		Instances: []checkpoint.LegacyInstance{{
			ID: "legacy-a", Service: "checkout", Address: "127.0.0.1:18081",
			Generation: 7, Running: true, Startup: true, Ready: true, Live: true, ObservedAt: at,
		}},
		Endpoints: []checkpoint.LegacyEndpoint{{Service: "checkout", Instance: "legacy-a", Address: "127.0.0.1:18081", Generation: 7, Published: true}},
	}
	var buf bytes.Buffer
	if err := checkpoint.WriteLegacyV1(&buf, legacy); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	a1 := pb12App(t, path)
	inst, ok := a1.Lifecycle.Get("legacy-a")
	if !ok || inst.Generation != 7 {
		t.Fatalf("legacy instance not migrated: %+v ok=%v", inst, ok)
	}
	// Migrated conditions carry LastSequence=1 per kind; new observations use
	// higher sequences.
	req := BatchRequest{Token: "legacy-migrated-token", Observations: []probe.Observation{
		pb12Obs("legacy-a", 7, probe.Readiness, 2, at.Add(1*time.Second), true),
		pb12Obs("legacy-a", 7, probe.Liveness, 2, at.Add(2*time.Second), true),
	}}
	resp, err := a1.Batch(req)
	if err != nil {
		t.Fatalf("batch on migrated state: %v", err)
	}
	ir := pb12InstanceResult(t, resp, "legacy-a")
	if !ir.Committed || ir.Decision == nil || !ir.Decision.Eligible {
		t.Fatalf("migrated instance batch result wrong: %+v", ir)
	}

	a2 := pb12App(t, path)
	if a2.Batches.Len() != 1 {
		t.Fatalf("token did not survive v2 re-save: len=%d", a2.Batches.Len())
	}
	replay, err := a2.Batch(req)
	if err != nil {
		t.Fatalf("replay after reload: %v", err)
	}
	if pb12Marshal(t, resp) != pb12Marshal(t, replay) {
		t.Fatal("legacy-migration token replay mismatch")
	}
	// The migrated published endpoint is still served after reload.
	if eps := a2.Publication.Published("checkout"); len(eps) != 1 || eps[0].Instance != "legacy-a" {
		t.Fatalf("legacy endpoint lost after restart: %+v", eps)
	}
}

// The remaining plural/verb-first route aliases mount the same handler.
func TestPB12BatchExtraAliasRoutes(t *testing.T) {
	a := pb12App(t, "")
	pb12Create(t, a, "a", "svc", 1, pb12Base)
	h := NewHTTP(a)
	for i, path := range []string{"/v1/observations/batches", "/v1/batch-observations"} {
		seq := uint64(i + 1)
		body := fmt.Sprintf(`{"token":"alias-%d","observations":[{"instance":"a","generation":1,"kind":"startup","sequence":%d,"started_at":"2026-11-30T08:00:0%dZ","finished_at":"2026-11-30T08:00:0%d.1Z","success":true}]}`, i, seq, seq, seq)
		code, decoded, raw := pb12PostRaw(t, h, path, []byte(body), nil)
		if code != http.StatusOK || decoded["outcome"] != BatchOutcomeCommitted {
			t.Fatalf("%s: code=%d body=%s", path, code, raw)
		}
	}
}

// Response results carry conventional "ok" flags; a top-level observation
// array body is accepted when the token arrives via the Idempotency-Key header.
func TestPB12BatchOKFlagsAndArrayBody(t *testing.T) {
	a := pb12App(t, "")
	pb12Create(t, a, "a", "svc", 1, pb12Base)
	h := NewHTTP(a)

	body := `{"token":"ok-flags","observations":[{"instance":"a","generation":1,"kind":"startup","sequence":1,"started_at":"2026-11-30T08:00:01Z","finished_at":"2026-11-30T08:00:01.1Z","success":true}]}`
	code, decoded, raw := pb12PostRaw(t, h, "/v1/observations/batch", []byte(body), nil)
	if code != http.StatusOK {
		t.Fatalf("ok-flags post code=%d body=%s", code, raw)
	}
	inst := decoded["instances"].([]any)[0].(map[string]any)
	if inst["ok"] != true || inst["committed"] != true {
		t.Fatalf("committed instance should have ok=true: %v", inst)
	}
	item := decoded["results"].([]any)[0].(map[string]any)
	if item["ok"] != true || item["committed"] != true || item["status_code"].(float64) != 200 {
		t.Fatalf("committed item wrong: %v", item)
	}

	// A failing group reports ok=false on both its instance and item.
	failBody := `{"token":"ok-fail","observations":[{"instance":"a","generation":1,"kind":"startup","sequence":1,"started_at":"2026-11-30T08:00:01Z","finished_at":"2026-11-30T08:00:01.1Z","success":true}]}`
	code, decoded, raw = pb12PostRaw(t, h, "/v1/observations/batch", []byte(failBody), nil)
	if code != http.StatusOK {
		t.Fatalf("fail batch should be processed with 200: %d %s", code, raw)
	}
	if decoded["outcome"] != BatchOutcomeFailed {
		t.Fatalf("outcome=%v body=%s", decoded["outcome"], raw)
	}
	failInst := decoded["instances"].([]any)[0].(map[string]any)
	failItem := decoded["results"].([]any)[0].(map[string]any)
	if failInst["ok"] != false || failItem["ok"] != false || failItem["status_code"].(float64) != 409 {
		t.Fatalf("failed results should carry ok=false/409: inst=%v item=%v", failInst, failItem)
	}

	// Top-level array body + header token, including byte-identical replay.
	arr := `[{"instance":"a","generation":1,"kind":"startup","sequence":2,"started_at":"2026-11-30T08:00:02Z","finished_at":"2026-11-30T08:00:02.1Z","success":true}]`
	hdr := map[string]string{"Idempotency-Key": "array-token"}
	code, decoded, raw1 := pb12PostRaw(t, h, "/v1/observations/batch", []byte(arr), hdr)
	if code != http.StatusOK || decoded["token"] != "array-token" || decoded["outcome"] != BatchOutcomeCommitted {
		t.Fatalf("array body post: code=%d decoded=%v raw=%s", code, decoded, raw1)
	}
	code, _, raw2 := pb12PostRaw(t, h, "/v1/observations/batch", []byte(arr), hdr)
	if code != http.StatusOK || raw1 != raw2 {
		t.Fatalf("array body replay failed: code=%d equal=%v", code, raw1 == raw2)
	}
}

// The batch store is wired into the checkpoint envelope: a round trip through
// checkpoint.Encode/Decode preserves token records and the digest still
// verifies.
func TestPB12CheckpointRoundTripPreservesBatches(t *testing.T) {
	a := pb12App(t, "")
	pb12Create(t, a, "a", "svc", 1, pb12Base)
	req := BatchRequest{Token: "codec-tok", Observations: pb12ReadyObservations("a", 1, pb12Base)}
	if _, err := a.Batch(req); err != nil {
		t.Fatal(err)
	}
	state := a.Snapshot(pb12Base.Add(6 * time.Second))
	var buf bytes.Buffer
	if err := checkpoint.Encode(&buf, state); err != nil {
		t.Fatal(err)
	}
	decoded, err := checkpoint.Decode(&buf)
	if err != nil {
		t.Fatalf("decode with batches: %v", err)
	}
	if len(decoded.Batches.Records) != 1 || decoded.Batches.Records[0].Token != "codec-tok" {
		t.Fatalf("batches not preserved through codec: %+v", decoded.Batches)
	}
	// Tampering with the state still fails the digest.
	raw := buf.Bytes()
	tampered := bytes.Replace(raw, []byte(`"codec-tok"`), []byte(`"codec-x"`), 1)
	if _, err := checkpoint.Decode(bytes.NewReader(tampered)); err == nil {
		t.Fatal("expected digest mismatch after tampering batch token")
	}
	// A v2 checkpoint without a batches section decodes fine.
	legacyStyle := checkpoint.State{Version: checkpoint.CurrentVersion, SavedAt: pb12Base}
	var b2 bytes.Buffer
	if err := checkpoint.Encode(&b2, legacyStyle); err != nil {
		t.Fatal(err)
	}
	// Encode fills version; the empty sub-states fail probe restore only at App
	// level, Decode itself must succeed and yield an empty batch store.
	s2, err := checkpoint.Decode(&b2)
	if err != nil {
		t.Fatalf("decode empty v2 state: %v", err)
	}
	if len(s2.Batches.Records) != 0 {
		t.Fatalf("expected no batch records, got %+v", s2.Batches.Records)
	}
}

// Compile-time guard that the batch package's conflict sentinel is reachable
// from the server contract.
var _ = batch.ErrTokenConflict
