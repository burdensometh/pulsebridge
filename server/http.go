package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"pulsebridge/lifecycle"
	"pulsebridge/probe"
)

type HTTP struct {
	App *App
	mux *http.ServeMux
}

func NewHTTP(app *App) *HTTP                                     { h := &HTTP{App: app, mux: http.NewServeMux()}; h.routes(); return h }
func (h *HTTP) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.mux.ServeHTTP(w, r) }
func (h *HTTP) routes() {
	h.mux.HandleFunc("/healthz", h.health)
	h.mux.HandleFunc("/v1/instances", h.instances)
	h.mux.HandleFunc("/v1/instances/", h.instanceAction)
	h.mux.HandleFunc("/v1/observations", h.observations)
	h.mux.HandleFunc("/v1/endpoints", h.endpoints)
	h.mux.HandleFunc("/v1/traffic/", h.traffic)
	h.mux.HandleFunc("/v1/advance", h.advance)
	h.mux.HandleFunc("/v1/snapshot", h.snapshot)
}
func (h *HTTP) health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		method(w)
		return
	}
	err := h.App.Validate()
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, err)
		return
	}
	write(w, http.StatusOK, map[string]any{"status": "ok"})
}
func (h *HTTP) instances(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		write(w, 200, h.App.Lifecycle.List())
	case http.MethodPost:
		var q CreateRequest
		if !decode(w, r, &q) {
			return
		}
		v, err := h.App.Create(q)
		if err != nil {
			writeErr(w, status(err), err)
			return
		}
		write(w, 201, v)
	default:
		method(w)
	}
}
func (h *HTTP) instanceAction(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 4 || parts[0] != "v1" || parts[1] != "instances" {
		http.NotFound(w, r)
		return
	}
	action := parts[3]
	if action != "terminate" && !isCancelTerminateAction(action) {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		method(w)
		return
	}
	if action == "terminate" {
		h.terminateInstance(w, r, parts[2])
		return
	}
	h.cancelTerminateInstance(w, r, parts[2])
}

// cancelTerminateActions lists the accepted URL spellings for revoking an
// in-progress termination. The canonical action is "cancel-terminate".
var cancelTerminateActions = map[string]bool{
	"cancel-terminate":   true,
	"cancel-termination": true,
	"cancel":             true,
	"cancel-drain":       true,
	"cancel-draining":    true,
	"revoke-drain":       true,
	"abort-termination":  true,
	"undo-termination":   true,
	"undrain":            true,
}

func isCancelTerminateAction(action string) bool { return cancelTerminateActions[action] }

func (h *HTTP) terminateInstance(w http.ResponseWriter, r *http.Request, id string) {
	var q struct {
		Generation uint64    `json:"generation"`
		At         time.Time `json:"at"`
		Grace      string    `json:"grace"`
	}
	if !decode(w, r, &q) {
		return
	}
	d, err := time.ParseDuration(q.Grace)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	v, err := h.App.Terminate(TerminateRequest{ID: id, Generation: q.Generation, At: q.At, Grace: d})
	if err != nil {
		writeErr(w, status(err), err)
		return
	}
	write(w, 200, v)
}

func (h *HTTP) cancelTerminateInstance(w http.ResponseWriter, r *http.Request, id string) {
	// Grace and reason are accepted for compatibility with terminate-shaped
	// request bodies but are not needed to cancel.
	var q struct {
		Generation uint64    `json:"generation"`
		At         time.Time `json:"at"`
		Grace      string    `json:"grace"`
		Reason     string    `json:"reason"`
	}
	if !decode(w, r, &q) {
		return
	}
	v, err := h.App.CancelTerminate(CancelTerminateRequest{ID: id, Generation: q.Generation, At: q.At})
	if err != nil {
		writeErr(w, status(err), err)
		return
	}
	write(w, 200, v)
}
func (h *HTTP) observations(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		method(w)
		return
	}
	var q probe.Observation
	if !decode(w, r, &q) {
		return
	}
	v, err := h.App.Observe(q)
	if err != nil {
		writeErr(w, status(err), err)
		return
	}
	write(w, 200, v)
}
func (h *HTTP) endpoints(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		method(w)
		return
	}
	if r.URL.Query().Get("all") == "true" {
		write(w, 200, h.App.Publication.All())
		return
	}
	write(w, 200, h.App.Publication.Published(r.URL.Query().Get("service")))
}
func (h *HTTP) traffic(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 4 || parts[0] != "v1" || parts[1] != "traffic" {
		http.NotFound(w, r)
		return
	}
	var q struct {
		Service string    `json:"service"`
		At      time.Time `json:"at"`
		Reason  string    `json:"reason"`
	}
	if !decode(w, r, &q) {
		return
	}
	var (
		v   any
		err error
	)
	switch {
	case r.Method == http.MethodPost && parts[3] == "open":
		v, err = h.App.OpenConnection(parts[2], q.Service, q.At)
	case r.Method == http.MethodPost && parts[3] == "close":
		v, err = h.App.CloseConnection(parts[2], q.Reason, q.At)
	default:
		method(w)
		return
	}
	if err != nil {
		writeErr(w, status(err), err)
		return
	}
	write(w, 200, v)
}
func (h *HTTP) advance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		method(w)
		return
	}
	var q struct {
		At time.Time `json:"at"`
	}
	if !decode(w, r, &q) {
		return
	}
	v, err := h.App.Advance(q.At)
	if err != nil {
		writeErr(w, status(err), err)
		return
	}
	write(w, 200, v)
}
func (h *HTTP) snapshot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		method(w)
		return
	}
	at := time.Now().UTC()
	if raw := r.URL.Query().Get("at"); raw != "" {
		parsed, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			writeErr(w, 400, err)
			return
		}
		at = parsed
	}
	write(w, 200, h.App.Snapshot(at))
}
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	defer r.Body.Close()
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeErr(w, 400, err)
		return false
	}
	return true
}
func write(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
func writeErr(w http.ResponseWriter, code int, err error) {
	write(w, code, map[string]string{"error": err.Error(), "status": strconv.Itoa(code)})
}
func method(w http.ResponseWriter) { writeErr(w, 405, errors.New("method not allowed")) }
func status(err error) int {
	switch {
	case errors.Is(err, lifecycle.ErrNotFound):
		return 404
	case errors.Is(err, lifecycle.ErrStaleGeneration), errors.Is(err, probe.ErrStale), errors.Is(err, probe.ErrOutOfOrder), errors.Is(err, lifecycle.ErrTerminationExpired):
		return 409
	default:
		return 422
	}
}
