package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"pulsebridge/batch"
	"pulsebridge/probe"
	"pulsebridge/qualification"
)

// MaxBatchObservations bounds the number of observations accepted in one
// batch request. The HTTP body is additionally capped by maxBatchBodyBytes.
const MaxBatchObservations = 4096

const maxBatchBodyBytes = 4 << 20 // 4 MiB

// Batch protocol outcomes.
const (
	BatchOutcomeCommitted = "committed" // every instance group committed
	BatchOutcomePartial   = "partial"   // some instance groups committed, some failed
	BatchOutcomeFailed    = "failed"    // every instance group failed
)

// Request-level batch errors. Per-instance failures are reported in the
// response body instead of rejecting the whole batch.
var (
	ErrBatchTokenRequired       = errors.New("batch token is required")
	ErrBatchObservationsMissing = errors.New("batch must contain at least one observation")
	ErrBatchTooLarge            = errors.New("batch exceeds the maximum number of observations")
)

// StatusError carries an explicit HTTP status code for an application error.
type StatusError struct {
	Code int
	Err  error
}

func (e *StatusError) Error() string { return e.Err.Error() }
func (e *StatusError) Unwrap() error { return e.Err }

func statusError(code int, err error) error { return &StatusError{Code: code, Err: err} }

func batchHTTPStatus(err error) int {
	var se *StatusError
	if errors.As(err, &se) {
		return se.Code
	}
	return status(err)
}

// BatchRequest is the new-agent batch protocol. The canonical fields are
// Token and Observations; the additional fields accept the common wire
// aliases used by rolling-upgrade agents and gateway conventions.
type BatchRequest struct {
	Token          string              `json:"token"`
	BatchToken     string              `json:"batch_token,omitempty"`
	IdempotencyKey string              `json:"idempotency_key,omitempty"`
	Key            string              `json:"key,omitempty"`
	BatchID        string              `json:"batch_id,omitempty"`
	Observations   []probe.Observation `json:"observations"`
	Items          []probe.Observation `json:"items,omitempty"`
	Entries        []probe.Observation `json:"entries,omitempty"`
	Records        []probe.Observation `json:"records,omitempty"`
}

// BatchObservationsRequest is an alias for callers that name the endpoint
// after its resource.
type BatchObservationsRequest = BatchRequest

// BatchObservationRequest is the singular-spelling alias.
type BatchObservationRequest = BatchRequest

// UnmarshalJSON accepts the canonical envelope plus common token/items
// aliases (including camelCase and header-style names) without rejecting
// unknown forward-compatible fields.
func (r *BatchRequest) UnmarshalJSON(data []byte) error {
	type wire BatchRequest
	var w wire
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	var head map[string]json.RawMessage
	if err := json.Unmarshal(data, &head); err != nil {
		return err
	}
	if w.Token == "" {
		for _, k := range []string{
			"batchToken", "idempotencyKey", "idempotency-token",
			"request_id", "requestId", "id",
		} {
			if raw, ok := head[k]; ok {
				var s string
				if err := json.Unmarshal(raw, &s); err == nil && s != "" {
					w.Token = s
					break
				}
			}
		}
	}
	if len(w.Observations) == 0 {
		for _, k := range []string{"obs", "batch"} {
			if raw, ok := head[k]; ok {
				var obs []probe.Observation
				if err := json.Unmarshal(raw, &obs); err == nil && len(obs) > 0 {
					w.Observations = obs
					break
				}
			}
		}
	}
	*r = BatchRequest(w)
	return nil
}

// Canonical resolves the wire aliases to the canonical token and observation
// list.
func (r BatchRequest) Canonical() (string, []probe.Observation) {
	token := firstNonEmpty(r.Token, r.BatchToken, r.IdempotencyKey, r.Key, r.BatchID)
	obs := r.Observations
	if len(obs) == 0 {
		obs = r.Items
	}
	if len(obs) == 0 {
		obs = r.Entries
	}
	if len(obs) == 0 {
		obs = r.Records
	}
	return token, obs
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// BatchResponse is the result of processing a batch. Results align one-to-one
// with the request observations in request order; Instances summarizes the
// atomic per-instance groups in order of first appearance.
type BatchResponse struct {
	Token      string                `json:"token"`
	BatchToken string                `json:"batch_token"`
	Outcome    string                `json:"outcome"`
	Total      int                   `json:"total"`
	Committed  int                   `json:"committed"`
	Failed     int                   `json:"failed"`
	Instances  []BatchInstanceResult `json:"instances"`
	Results    []BatchItemResult     `json:"results"`
}

// BatchResult is an alias for the batch response.
type BatchResult = BatchResponse

// BatchObservationsResponse is an alias for the batch response.
type BatchObservationsResponse = BatchResponse

// BatchObservationResponse is the singular-spelling alias.
type BatchObservationResponse = BatchResponse

// BatchInstanceResult reports the atomic outcome for one instance group.
type BatchInstanceResult struct {
	Instance   string                  `json:"instance"`
	Generation uint64                  `json:"generation"`
	Committed  bool                    `json:"committed"`
	OK         bool                    `json:"ok"`
	Outcome    string                  `json:"outcome"`
	Observed   int                     `json:"observed"`
	Sequences  []uint64                `json:"sequences,omitempty"`
	StatusCode int                     `json:"status_code"`
	Error      string                  `json:"error,omitempty"`
	Decision   *qualification.Decision `json:"decision,omitempty"`
}

// BatchItemResult reports the disposition of a single request observation.
type BatchItemResult struct {
	Index      int        `json:"index"`
	Instance   string     `json:"instance"`
	Generation uint64     `json:"generation"`
	Kind       probe.Kind `json:"kind"`
	Sequence   uint64     `json:"sequence"`
	Committed  bool       `json:"committed"`
	OK         bool       `json:"ok"`
	StatusCode int        `json:"status_code"`
	Error      string     `json:"error,omitempty"`
}

// Batch processes an observation batch under an idempotency token.
//
// Observations are grouped by instance in request order. Each instance group
// is validated and committed atomically: either every observation of the
// group advances that instance's probe/qualification/publication state, or
// none does. Failure of one group never affects other groups and never advances
// the failed instance's per-kind sequence fence. A repeated token with the same
// payload returns the originally recorded response without reprocessing; the
// record is checkpointed and remains effective after restart.
func (a *App) Batch(req BatchRequest) (BatchResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	token, obs := req.Canonical()
	if token == "" {
		return BatchResponse{}, statusError(http.StatusBadRequest, ErrBatchTokenRequired)
	}
	if len(obs) == 0 {
		return BatchResponse{}, statusError(http.StatusBadRequest, ErrBatchObservationsMissing)
	}
	if len(obs) > MaxBatchObservations {
		return BatchResponse{}, statusError(http.StatusBadRequest, fmt.Errorf("%w: %d observations, limit %d", ErrBatchTooLarge, len(obs), MaxBatchObservations))
	}

	// Fingerprint the canonical payload so alias spelling cannot mask a
	// genuinely different request reusing the same token.
	fp := batch.Fingerprint(struct {
		Observations []probe.Observation `json:"observations"`
	}{Observations: obs})

	if rec, ok := a.Batches.Get(token); ok {
		if rec.Fingerprint != fp {
			return BatchResponse{}, statusError(http.StatusConflict,
				fmt.Errorf("%w: token=%s", batch.ErrTokenConflict, token))
		}
		var resp BatchResponse
		if err := json.Unmarshal(rec.Body, &resp); err != nil {
			return BatchResponse{}, fmt.Errorf("restore recorded batch result for %q: %w", token, err)
		}
		return resp, nil
	}

	resp := a.processBatchLocked(token, obs)

	body, err := json.Marshal(resp)
	if err != nil {
		return BatchResponse{}, err
	}
	savedAt := batchSavedAt(obs)
	rec := batch.Record{Token: token, Fingerprint: fp, Status: http.StatusOK, Body: body, CreatedAt: savedAt}
	if _, existed := a.Batches.Put(rec); existed {
		// Defensive: App.mu serializes callers, so a new token cannot appear
		// between Get and Put. If it does, replay the recorded outcome.
		existing, _ := a.Batches.Get(token)
		var replay BatchResponse
		if err := json.Unmarshal(existing.Body, &replay); err == nil {
			return replay, nil
		}
	}

	if err := a.persist(savedAt); err != nil {
		// The outcome is not durable. Drop the in-memory dedup record so a
		// client retry is reprocessed with the normal at-least-once path,
		// matching the single-observation endpoint's save semantics.
		a.Batches.Delete(token)
		return resp, err
	}
	return resp, nil
}

// BatchObserve, ObserveBatch and SubmitBatch are descriptive aliases for
// App.Batch for callers that prefer a verb-first name.
func (a *App) BatchObserve(req BatchRequest) (BatchResponse, error) { return a.Batch(req) }
func (a *App) ObserveBatch(req BatchRequest) (BatchResponse, error) { return a.Batch(req) }
func (a *App) SubmitBatch(req BatchRequest) (BatchResponse, error)  { return a.Batch(req) }

func (a *App) processBatchLocked(token string, obs []probe.Observation) BatchResponse {
	resp := BatchResponse{
		Token:      token,
		BatchToken: token,
		Total:      len(obs),
		Instances:  []BatchInstanceResult{},
		Results:    make([]BatchItemResult, len(obs)),
	}

	order := make([]string, 0)
	groups := make(map[string][]int)
	for i, o := range obs {
		resp.Results[i] = BatchItemResult{
			Index:      i,
			Instance:   o.Instance,
			Generation: o.Generation,
			Kind:       o.Kind,
			Sequence:   o.Sequence,
		}
		if _, seen := groups[o.Instance]; !seen {
			order = append(order, o.Instance)
		}
		groups[o.Instance] = append(groups[o.Instance], i)
	}

	for _, id := range order {
		idxs := groups[id]
		group := make([]probe.Observation, len(idxs))
		sequences := make([]uint64, 0, len(idxs))
		for j, idx := range idxs {
			group[j] = obs[idx]
			sequences = append(sequences, obs[idx].Sequence)
		}

		ir := BatchInstanceResult{Instance: id, Observed: len(group), Sequences: sequences}

		inst, ok := a.Lifecycle.Get(id)
		if !ok {
			ir.StatusCode = http.StatusNotFound
			ir.Outcome = BatchOutcomeFailed
			ir.Error = ErrNotFoundText
			markBatchItems(resp.Results, idxs, false, http.StatusNotFound, ir.Error, 0)
			resp.Failed++
			resp.Instances = append(resp.Instances, ir)
			continue
		}
		ir.Generation = inst.Generation

		// Validate the whole group against a private copy first: no probe
		// state changes until every observation in the group is accepted.
		tentative, failedAt, err := a.Probes.PreviewGroup(id, group)
		if err != nil {
			code := batchHTTPStatus(err)
			ir.StatusCode = code
			ir.Outcome = BatchOutcomeFailed
			ir.Error = err.Error()
			markBatchItems(resp.Results, idxs, false, code, err.Error(), failedAt)
			resp.Failed++
			resp.Instances = append(resp.Instances, ir)
			continue
		}

		lastAt := group[len(group)-1].FinishedAt
		d, err := a.Qualification.Evaluate(inst, tentative, lastAt)
		if err != nil {
			code := batchHTTPStatus(err)
			ir.StatusCode = code
			ir.Outcome = BatchOutcomeFailed
			ir.Error = err.Error()
			markBatchItems(resp.Results, idxs, false, code, err.Error(), len(idxs)-1)
			resp.Failed++
			resp.Instances = append(resp.Instances, ir)
			continue
		}
		if _, _, err := a.Publication.Apply(inst, d, lastAt); err != nil {
			code := batchHTTPStatus(err)
			ir.StatusCode = code
			ir.Outcome = BatchOutcomeFailed
			ir.Error = err.Error()
			markBatchItems(resp.Results, idxs, false, code, err.Error(), len(idxs)-1)
			resp.Failed++
			resp.Instances = append(resp.Instances, ir)
			continue
		}

		// All domain decisions for the group succeeded; publish the probe
		// state atomically as the group commit point.
		a.Probes.CommitState(tentative)

		dCopy := d
		ir.Committed = true
		ir.OK = true
		ir.Outcome = BatchOutcomeCommitted
		ir.StatusCode = http.StatusOK
		ir.Decision = &dCopy
		for _, idx := range idxs {
			resp.Results[idx].Committed = true
			resp.Results[idx].OK = true
			resp.Results[idx].StatusCode = http.StatusOK
		}
		resp.Committed++
		resp.Instances = append(resp.Instances, ir)
	}

	switch {
	case resp.Failed == 0:
		resp.Outcome = BatchOutcomeCommitted
	case resp.Committed == 0:
		resp.Outcome = BatchOutcomeFailed
	default:
		resp.Outcome = BatchOutcomePartial
	}
	return resp
}

// ErrNotFoundText is the stable message used for batch groups whose instance
// does not exist; the single-observation path returns the wrapped sentinel
// instead, which the HTTP status mapper turns into 404.
const ErrNotFoundText = "instance not found"

func markBatchItems(items []BatchItemResult, idxs []int, committed bool, code int, errMsg string, failedGroupIndex int) {
	for j, globalIdx := range idxs {
		items[globalIdx].Committed = committed
		items[globalIdx].OK = committed
		items[globalIdx].StatusCode = code
		if !committed && j == failedGroupIndex {
			items[globalIdx].Error = errMsg
		}
	}
}

func batchSavedAt(obs []probe.Observation) time.Time {
	var latest time.Time
	for _, o := range obs {
		if o.FinishedAt.After(latest) {
			latest = o.FinishedAt
		}
	}
	if !latest.IsZero() {
		return latest
	}
	for _, o := range obs {
		if o.StartedAt.After(latest) {
			latest = o.StartedAt
		}
	}
	if latest.IsZero() {
		return time.Now().UTC()
	}
	return latest
}

// decodeBatchRequest reads and normalizes a batch request body.
func decodeBatchRequest(w http.ResponseWriter, r *http.Request) (BatchRequest, error) {
	defer r.Body.Close()
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBatchBodyBytes))
	if err != nil {
		return BatchRequest{}, err
	}
	req, err := decodeBatchBytes(raw)
	if err != nil {
		return BatchRequest{}, err
	}
	if token, _ := req.Canonical(); token == "" {
		switch {
		case r.Header.Get("Idempotency-Key") != "":
			req.Token = r.Header.Get("Idempotency-Key")
		case r.Header.Get("X-Batch-Token") != "":
			req.Token = r.Header.Get("X-Batch-Token")
		case r.URL.Query().Get("token") != "":
			req.Token = r.URL.Query().Get("token")
		}
	}
	return req, nil
}

func decodeBatchBytes(raw []byte) (BatchRequest, error) {
	// Some new agents send the observation array directly as the body and
	// carry the token in the Idempotency-Key/X-Batch-Token header or ?token=.
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var obs []probe.Observation
		if err := json.Unmarshal(trimmed, &obs); err != nil {
			return BatchRequest{}, err
		}
		return BatchRequest{Observations: obs}, nil
	}
	var req BatchRequest
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&req); err != nil {
		return BatchRequest{}, err
	}
	return req, nil
}

// looksLikeBatch is a dispatch heuristic for the legacy /v1/observations
// endpoint: a body carrying both a token-style key and an observation-array
// key is a batch envelope; anything else is decoded as a single observation
// with the original strict decoder.
func looksLikeBatch(raw []byte) bool {
	var head map[string]json.RawMessage
	if err := json.Unmarshal(raw, &head); err != nil {
		return false
	}
	hasToken := false
	for _, k := range []string{"token", "batch_token", "batchToken", "idempotency_key", "idempotencyKey", "idempotency-token", "key", "batch_id", "batchId", "request_id", "requestId", "id"} {
		if _, ok := head[k]; ok {
			hasToken = true
			break
		}
	}
	if !hasToken {
		return false
	}
	for _, k := range []string{"observations", "items", "entries", "records", "obs", "batch"} {
		raw, ok := head[k]
		if !ok {
			continue
		}
		var arr []json.RawMessage
		if err := json.Unmarshal(raw, &arr); err == nil && len(arr) > 0 {
			return true
		}
	}
	return false
}

// batchObservations is the handler for the new batch protocol. It is mounted
// at /v1/observations/batch and at a small set of equivalent alias paths.
func (h *HTTP) batchObservations(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		method(w)
		return
	}
	req, err := decodeBatchRequest(w, r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	resp, err := h.App.Batch(req)
	if err != nil {
		writeErr(w, batchHTTPStatus(err), err)
		return
	}
	write(w, http.StatusOK, resp)
}

// batchViaObservations handles a batch envelope posted to the legacy
// /v1/observations path. It shares the batch handler's processing contract;
// genuine single-observation requests keep the original handler unchanged.
func (h *HTTP) batchViaObservations(w http.ResponseWriter, r *http.Request, raw []byte) {
	req, err := decodeBatchBytes(raw)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if token, _ := req.Canonical(); token == "" {
		switch {
		case r.Header.Get("Idempotency-Key") != "":
			req.Token = r.Header.Get("Idempotency-Key")
		case r.Header.Get("X-Batch-Token") != "":
			req.Token = r.Header.Get("X-Batch-Token")
		}
	}
	resp, err := h.App.Batch(req)
	if err != nil {
		writeErr(w, batchHTTPStatus(err), err)
		return
	}
	write(w, http.StatusOK, resp)
}
