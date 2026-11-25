package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"pulsebridge/server"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address")
	state := flag.String("state", "./var/state.json", "checkpoint file (empty disables persistence)")
	flag.Parse()
	app, err := server.LoadOrNew(*state)
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{Addr: *listen, Handler: server.NewHTTP(app), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second}
	log.Printf("pulsebridge listening on %s", *listen)
	log.Fatal(srv.ListenAndServe())
}
