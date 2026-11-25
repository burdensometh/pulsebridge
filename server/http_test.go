package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
