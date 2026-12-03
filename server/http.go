package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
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
	h.mux.HandleFunc("/v1/startup-checks", h.startupChecks)
	h.mux.HandleFunc("/v1/startup-checks/", h.startupCheckAction)
	// Alternative naming for the same startup sub-check configuration API.
	h.mux.HandleFunc("/v1/startup-config", h.startupChecks)
	h.mux.HandleFunc("/v1/startup-config/", h.startupCheckAction)
	h.mux.HandleFunc("/v1/startup", h.startupChecks)
	h.mux.HandleFunc("/v1/startup/", h.startupCheckAction)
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
	if len(parts) != 4 || parts[0] != "v1" || parts[1] != "instances" || parts[3] != "terminate" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		method(w)
		return
	}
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
	v, err := h.App.Terminate(TerminateRequest{ID: parts[2], Generation: q.Generation, At: q.At, Grace: d})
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

// startupChecks handles the complete named startup sub-check configuration
// set: GET lists it, POST/PUT replaces it atomically. Request bodies accept
// either a bare JSON array of checks or an object {"at": "...", "checks": [...]}.
func (h *HTTP) startupChecks(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		write(w, http.StatusOK, h.App.StartupChecks())
	case http.MethodPost, http.MethodPut:
		checks, at, ok := decodeStartupCheckSet(w, r)
		if !ok {
			return
		}
		got, err := h.App.ConfigureStartupChecks(checks, at)
		if err != nil {
			writeErr(w, status(err), err)
			return
		}
		write(w, http.StatusOK, got)
	default:
		method(w)
	}
}

// startupCheckAction handles a single named startup sub-check: GET one
// configuration, PUT/POST upsert it, DELETE remove it.
func (h *HTTP) startupCheckAction(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 3 || parts[0] != "v1" || (parts[1] != "startup-checks" && parts[1] != "startup-config" && parts[1] != "startup") {
		http.NotFound(w, r)
		return
	}
	name := parts[2]
	switch r.Method {
	case http.MethodGet:
		c, ok := h.App.StartupCheck(name)
		if !ok {
			writeErr(w, http.StatusNotFound, probe.ErrUnknownStartupCheck)
			return
		}
		write(w, http.StatusOK, c)
	case http.MethodPost, http.MethodPut:
		var q struct {
			Name             string        `json:"name"`
			Policy           probe.Policy  `json:"policy"`
			Required         bool          `json:"required"`
			Optional         bool          `json:"optional"`
			Period           time.Duration `json:"period"`
			Timeout          time.Duration `json:"timeout"`
			SuccessThreshold int           `json:"success_threshold"`
			FailureThreshold int           `json:"failure_threshold"`
			InitialDelay     time.Duration `json:"initial_delay"`
			At               time.Time     `json:"at"`
		}
		if !decode(w, r, &q) {
			return
		}
		c := probe.StartupCheck{
			Name:             q.Name,
			Policy:           q.Policy,
			Required:         q.Required,
			Optional:         q.Optional,
			Period:           q.Period,
			Timeout:          q.Timeout,
			SuccessThreshold: q.SuccessThreshold,
			FailureThreshold: q.FailureThreshold,
			InitialDelay:     q.InitialDelay,
		}
		if c.Name == "" {
			c.Name = name
		}
		if err := h.App.UpsertStartupCheck(c, q.At); err != nil {
			writeErr(w, status(err), err)
			return
		}
		got, ok := h.App.StartupCheck(c.Name)
		if !ok {
			writeErr(w, http.StatusInternalServerError, errors.New("startup check missing after upsert"))
			return
		}
		write(w, http.StatusOK, got)
	case http.MethodDelete:
		var q struct {
			At time.Time `json:"at"`
		}
		if r.Body != nil {
			raw, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			_ = json.Unmarshal(raw, &q)
		}
		if err := h.App.RemoveStartupCheck(name, q.At); err != nil {
			writeErr(w, status(err), err)
			return
		}
		write(w, http.StatusOK, map[string]any{"deleted": name})
	default:
		method(w)
	}
}

// decodeStartupCheckSet parses a full-set startup check configuration request.
func decodeStartupCheckSet(w http.ResponseWriter, r *http.Request) ([]probe.StartupCheck, time.Time, bool) {
	defer r.Body.Close()
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return nil, time.Time{}, false
	}
	var arr []probe.StartupCheck
	if err := json.Unmarshal(raw, &arr); err == nil {
		return arr, time.Time{}, true
	}
	var env struct {
		At            time.Time            `json:"at"`
		Checks        []probe.StartupCheck `json:"checks"`
		StartupChecks []probe.StartupCheck `json:"startup_checks"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&env); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return nil, time.Time{}, false
	}
	checks := env.Checks
	if len(checks) == 0 {
		checks = env.StartupChecks
	}
	return checks, env.At, true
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
	case errors.Is(err, probe.ErrUnknownStartupCheck):
		return 404
	case errors.Is(err, probe.ErrInvalidStartupCheck):
		return 400
	case errors.Is(err, lifecycle.ErrStaleGeneration), errors.Is(err, probe.ErrStale), errors.Is(err, probe.ErrOutOfOrder):
		return 409
	default:
		return 422
	}
}
