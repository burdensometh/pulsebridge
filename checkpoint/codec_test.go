package checkpoint

import (
	"bytes"
	"testing"
	"time"
)

func TestLegacyMigrationAndDigest(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var old bytes.Buffer
	if err := WriteLegacyV1(&old, LegacyV1{Version: 1, SavedAt: at, Instances: []LegacyInstance{{ID: "a", Service: "svc", Address: "x", Generation: 1, Running: true, Startup: true, Ready: true, Live: true, ObservedAt: at}}, Endpoints: []LegacyEndpoint{{Service: "svc", Instance: "a", Address: "x", Generation: 1, Published: true}}}); err != nil {
		t.Fatal(err)
	}
	s, err := Decode(bytes.NewReader(old.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if s.Version != 2 || len(s.Publication.Endpoints) != 1 || !s.Publication.Endpoints[0].Published {
		t.Fatalf("bad migration: %+v", s)
	}
	var current bytes.Buffer
	if err := Encode(&current, s); err != nil {
		t.Fatal(err)
	}
	raw := bytes.Replace(current.Bytes(), []byte("\"service\":\"svc\""), []byte("\"service\":\"svx\""), 1)
	if _, err := Decode(bytes.NewReader(raw)); err == nil {
		t.Fatal("expected tamper rejection")
	}
}
