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

## Observation protocols and rolling upgrade

Two agent generations coexist during a rolling upgrade and both are accepted:

- **Legacy agents** post one `probe.Observation` per request to
  `POST /v1/observations`. The response is the `qualification.Decision` object
  and the status codes are unchanged (`200` success; `404` unknown instance;
  `409` stale generation or out-of-order sequence; `400` malformed/unknown
  fields; `422` other validation errors).
- **New agents** post a batch to `POST /v1/observations/batch` (also mounted at
  `/v1/observations/batches`, `/v1/observation-batches`,
  `/v1/batch-observations`, and `/v1/batches`; a batch envelope posted to the
  legacy `/v1/observations` path is dispatched to the same handler):

  ```json
  {
    "token": "batch-uuid-or-other-stable-idempotency-key",
    "observations": [ { "...": "probe.Observation fields" } ]
  }
  ```

  `token` may also arrive as `batch_token`/`idempotency_key`/`batch_id` or the
  `Idempotency-Key` header; the observation array may be named `items`,
  `entries`, or `records`.

  Semantics:

  - Observations are grouped by `instance` in request order. Each instance group
    is **committed atomically**: all of its observations advance that instance's
    probe conditions and the resulting qualification/publication state, or none
    do. A rejected group never advances the instance's per-kind `sequence`
    fence, so its sequences can be retried unchanged.
  - A failure of one instance group does not affect any other group. The batch
    request itself is processed and returns `200`; the body carries
    `outcome` (`committed` | `partial` | `failed`), per-instance results in
    `instances[]` (with `committed`, `status_code`, `error`, and the final
    `decision`), and one `results[]` entry per request observation. Request-level
    problems (missing token, empty/oversized batch, malformed JSON) return
    `400`; reusing a token with a different payload returns `409`.
  - Repeating a `token` with the same payload returns the **original recorded
    response** (same per-instance outcomes and statuses) without reprocessing.
    Token records are stored in the checkpoint (`batches.records`), so
    deduplication and original-result replay keep working after a restart;
    replay does not create new qualification/publication revisions.

## Compatibility sample

`go run ./cmd/pulsebridge-v1 -out samples/v1/state.json` writes the real legacy
v1 checkpoint consumed by the current loader. The loader migrates it in memory;
the next successful save is v2.

