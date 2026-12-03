package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"pulsebridge/probe"
	"testing"
	"time"
)

func TestHTTPCreateAndSnapshot(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	h := NewHTTP(a)
	body, _ := json.Marshal(CreateRequest{ID: "a", Service: "svc", Address: "127.0.0.1:1", Generation: 1, At: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)})
	r := httptest.NewRequest(http.MethodPost, "/v1/instances", bytes.NewReader(body))
	r.Header.Set("content-type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 201 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/snapshot", nil))
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	var state map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &state); err != nil {
		t.Fatal(err)
	}
	if _, ok := state["lifecycle"]; !ok {
		t.Fatal("snapshot lacks lifecycle")
	}
}

func TestHTTPProbeTakeover(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	h := NewHTTP(a)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	body, _ := json.Marshal(CreateRequest{ID: "a", Service: "svc", Address: "127.0.0.1:1", Generation: 1, At: at})
	r := httptest.NewRequest(http.MethodPost, "/v1/instances", bytes.NewReader(body))
	r.Header.Set("content-type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 201 {
		t.Fatalf("create: %d %s", w.Code, w.Body.String())
	}
	takeover := func(session uint64) *httptest.ResponseRecorder {
		b, _ := json.Marshal(map[string]any{"generation": 1, "session": session, "at": at.Add(time.Minute)})
		req := httptest.NewRequest(http.MethodPost, "/v1/instances/a/probe-takeover", bytes.NewReader(b))
		req.Header.Set("content-type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	w = takeover(2)
	if w.Code != 200 {
		t.Fatalf("takeover: %d %s", w.Code, w.Body.String())
	}
	var st probe.InstanceState
	if err := json.Unmarshal(w.Body.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	if st.Session != 2 {
		t.Fatalf("session not advanced: %+v", st)
	}
	if w = takeover(2); w.Code != 409 {
		t.Fatalf("replayed takeover: %d %s", w.Code, w.Body.String())
	}
}
