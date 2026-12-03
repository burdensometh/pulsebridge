package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHTTPCapacityEndpointAndMaxConnectionsField(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	h := NewHTTP(a)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	body, _ := json.Marshal(CreateRequest{ID: "a", Service: "svc", Address: "127.0.0.1:1", Generation: 1, MaxConnections: 2, At: base})
	r := httptest.NewRequest(http.MethodPost, "/v1/instances", bytes.NewReader(body))
	r.Header.Set("content-type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 201 {
		t.Fatalf("create status %d: %s", w.Code, w.Body.String())
	}
	var inst map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &inst); err != nil {
		t.Fatal(err)
	}
	if max, _ := inst["max_connections"].(float64); max != 2 {
		t.Fatalf("instance did not persist max_connections: %v", inst["max_connections"])
	}
	// Not published yet (no probes): capacity list is empty but reachable.
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/capacity?service=svc", nil))
	if w.Code != 200 {
		t.Fatalf("capacity status %d: %s", w.Code, w.Body.String())
	}
}

func TestHTTPCapacityRejectsWrongMethod(t *testing.T) {
	a, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	h := NewHTTP(a)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/capacity", nil))
	if w.Code != 405 {
		t.Fatalf("want 405, got %d", w.Code)
	}
}
