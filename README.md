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
`POST /v1/traffic/{id}/open` expose the main flows. `GET /v1/snapshot` returns a
single comparable view of instances, probe status, endpoint ownership and
connections. All timestamps are RFC3339Nano and all mutating requests accept a
caller supplied timestamp so deterministic scenarios need no wall-clock sleeps.

## Incremental watch and compaction floor

Every endpoint state change gets a dense, monotonic `revision` (the same space as
`publisher.Change.Revision`). Observers hold a cursor equal to the last revision
they applied and poll:

```sh
curl -s 'http://127.0.0.1:8080/v1/watch?cursor=7'
```

The response is a `watch` result with `cursor` (the head revision to use next),
`floor` (the compaction lower bound), `head`, `resync`, and either:

- `changes` — when `floor <= cursor <= head`, exactly the revisions strictly
  greater than the cursor, in ascending order; or
- `snapshot` — when `cursor < floor` (the observer missed compacted history) or
  the cursor is otherwise unusable: the full recomputable materialized view of
  every endpoint at `head`, with `resync: true` and a fresh `cursor` equal to
  `head`. The observer replaces its state with the snapshot and continues from
  the returned cursor.

Compaction trims the retained change prefix and advances the floor:

```sh
curl -s -X POST http://127.0.0.1:8080/v1/compact \
  -H 'content-type: application/json' -d '{"through": 6}'
```

`through` is the highest revision whose records are removed; the floor becomes
`through`. The floor is monotonic (compacting below it is rejected with HTTP
400) and is persisted in the checkpoint (`publication.floor`) together with the
revision counter, so a restart never moves either backwards. Compaction only
trims the log — the materialized endpoint map is never rebuilt or renumbered —
so a withdrawal followed by a republish of the same endpoint keeps its true
order and final state. Route aliases `GET /v1/endpoints/watch`,
`GET /v1/publications/watch`, `POST /v1/endpoints/compact` and
`POST /v1/publications/compact` accept the same contract (cursor aliases
`after`/`revision`/`since`; bound aliases `floor`/`compact_through`/
`compacted_through`/`before`). The Go entry points are
`publisher.Catalog.Watch` / `CompactThrough` and `server.App.Watch` / `Compact`.

## Compatibility sample

`go run ./cmd/pulsebridge-v1 -out samples/v1/state.json` writes the real legacy
v1 checkpoint consumed by the current loader. The loader migrates it in memory;
the next successful save is v2.

