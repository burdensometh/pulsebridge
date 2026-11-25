package main

import (
	"flag"
	"log"
	"os"
	"path/filepath"
	"time"

	"pulsebridge/checkpoint"
)

func main() {
	out := flag.String("out", "samples/v1/state.json", "legacy output file")
	flag.Parse()
	at := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)
	s := checkpoint.LegacyV1{Version: 1, SavedAt: at, Instances: []checkpoint.LegacyInstance{{ID: "legacy-a", Service: "checkout", Address: "127.0.0.1:18081", Generation: 7, Running: true, Startup: true, Ready: true, Live: true, ObservedAt: at}, {ID: "legacy-b", Service: "checkout", Address: "127.0.0.1:18082", Generation: 2, Running: true, Startup: true, Ready: false, Live: true, ObservedAt: at}}, Endpoints: []checkpoint.LegacyEndpoint{{Service: "checkout", Instance: "legacy-a", Address: "127.0.0.1:18081", Generation: 7, Published: true}, {Service: "checkout", Instance: "legacy-b", Address: "127.0.0.1:18082", Generation: 2, Published: false}}}
	if err := os.MkdirAll(filepath.Dir(*out), 0755); err != nil {
		log.Fatal(err)
	}
	f, err := os.Create(*out)
	if err != nil {
		log.Fatal(err)
	}
	if err := checkpoint.WriteLegacyV1(f, s); err != nil {
		f.Close()
		log.Fatal(err)
	}
	if err := f.Close(); err != nil {
		log.Fatal(err)
	}
	log.Printf("wrote %s", *out)
}
