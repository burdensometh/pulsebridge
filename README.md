# PulseBridge

PulseBridge is a small, self-contained control plane for deciding when a local
container instance may be published as a service endpoint. It keeps startup,
readiness and liveness observations distinct, fences observations by container
generation, publishes endpoint revisions, drains existing connections during a
termination grace period, and persists a restartable checkpoint.

The repository intentionally models one node and local instances. It does not
perform rollout weighting or cross-cluster service projection.

## Run

```sh
go test ./...
go run ./cmd/pulsebridge -listen 127.0.0.1:8080 -state ./var/state.json
./scripts/demo.sh
```

The HTTP API is JSON-only. `POST /v1/instances`, `POST /v1/observations`,
`POST /v1/instances/{id}/terminate`, `GET /v1/endpoints`, and
`POST /v1/traffic/{id}/open` expose the main flows. `GET /v1/capacity` reports
per-endpoint slot usage, `GET /v1/snapshot` returns a single comparable view of
instances, probe status, endpoint ownership and connections. All timestamps are
RFC3339Nano and all mutating requests accept a caller supplied timestamp so
deterministic scenarios need no wall-clock sleeps.

## Connection capacity

Every instance declares a `max_connections` limit when created (per instance
generation; `0` means unlimited). The value is mirrored onto its published
endpoint. When routing `POST /v1/traffic/{id}/open`, endpoints that already
hold their limit of live (`open` or `draining`) connections are skipped: they
stay published, healthy and visible in `GET /v1/endpoints`, they simply receive
no new connections until a slot frees. If every endpoint is full the request is
rejected with `no published endpoint with available capacity` and the rejection
is recorded as an attempt.

Slots are never stored as a counter. Live usage is derived from the connection
ledger keyed by instance **and generation**, so:

- an open retry carrying the same connection id is idempotent — it returns the
  existing connection and never occupies a second slot, even after that
  connection closed;
- an active close (`POST /v1/traffic/{id}/close`) and drain-grace expiry both
  release the slot because the connection leaves the live set;
- a late close from an old instance generation cannot release slots held by the
  generation that replaced it;
- after a restart the available capacity is recomputed from the restored
  connections and always matches the connections that are actually alive.

`GET /v1/capacity?service=<name>` returns one entry per published endpoint with
`max_connections`, `live_connections` and `available_connections` (`-1` for
unlimited pools).

## Compatibility sample

`go run ./cmd/pulsebridge-v1 -out samples/v1/state.json` writes the real legacy
v1 checkpoint consumed by the current loader. The loader migrates it in memory;
the next successful save is v2.

