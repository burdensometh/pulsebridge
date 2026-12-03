package batch

import (
	"encoding/json"
	"testing"
	"time"
)

func TestPB12StorePutGetAndRestore(t *testing.T) {
	s := NewStore()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rec := Record{Token: "tok-1", Fingerprint: "fp", Status: 200, Body: json.RawMessage(`{"token":"tok-1","outcome":"committed"}`), CreatedAt: at}
	got, existed := s.Put(rec)
	if existed || got.Token != "tok-1" {
		t.Fatalf("unexpected put result: %+v existed=%v", got, existed)
	}
	if _, existed := s.Put(rec); !existed {
		t.Fatal("duplicate token must be reported as existing")
	}
	if s.Len() != 1 {
		t.Fatalf("store len = %d, want 1", s.Len())
	}
	loaded, ok := s.Get("tok-1")
	if !ok || string(loaded.Body) != string(rec.Body) {
		t.Fatalf("get mismatch: %+v ok=%v", loaded, ok)
	}

	// Export -> restore into a fresh store (simulates restart).
	st := s.Export()
	s2 := NewStore()
	if err := s2.Restore(st); err != nil {
		t.Fatal(err)
	}
	if s2.Len() != 1 {
		t.Fatalf("restored len = %d", s2.Len())
	}
	again, ok := s2.Get("tok-1")
	if !ok || again.Fingerprint != "fp" || again.Status != 200 {
		t.Fatalf("restored record mismatch: %+v ok=%v", again, ok)
	}

	// A restored store still dedupes: putting the same token keeps original.
	if _, existed := s2.Put(Record{Token: "tok-1", Fingerprint: "different", Body: json.RawMessage(`{}`)}); !existed {
		t.Fatal("restored token must still dedupe")
	}
	kept, _ := s2.Get("tok-1")
	if kept.Fingerprint != "fp" {
		t.Fatal("duplicate put overwrote original record")
	}

	s2.Delete("tok-1")
	if s2.Len() != 0 {
		t.Fatal("delete did not remove record")
	}
}

func TestPB12StoreRestoreRejectsBadRecords(t *testing.T) {
	for name, st := range map[string]State{
		"empty token":  {Records: []Record{{Token: "", Body: json.RawMessage(`{}`)}}},
		"empty body":   {Records: []Record{{Token: "x", Body: nil}}},
		"invalid json": {Records: []Record{{Token: "x", Body: json.RawMessage(`nope`)}}},
		"duplicate token": {Records: []Record{
			{Token: "x", Body: json.RawMessage(`{}`)},
			{Token: "x", Body: json.RawMessage(`{}`)},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := NewStore().Restore(st); err == nil {
				t.Fatal("expected restore error")
			}
		})
	}
}

func TestPB12FingerprintStable(t *testing.T) {
	v := struct {
		A int    `json:"a"`
		B string `json:"b"`
	}{A: 1, B: "x"}
	f1 := Fingerprint(v)
	f2 := Fingerprint(struct {
		A int    `json:"a"`
		B string `json:"b"`
	}{A: 1, B: "x"})
	if f1 != f2 || len(f1) != 64 {
		t.Fatalf("fingerprint not stable: %q %q", f1, f2)
	}
	if Fingerprint(struct {
		A int `json:"a"`
	}{A: 2}) == f1 {
		t.Fatal("fingerprint did not change with payload")
	}
}
