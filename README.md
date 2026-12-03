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
`POST /v1/instances/{id}/terminate`, `POST /v1/instances/{id}/cancel-terminate`,
`GET /v1/endpoints`, and
`POST /v1/traffic/{id}/open` expose the main flows. `GET /v1/snapshot` returns a
single comparable view of instances, probe status, endpoint ownership and
connections. All timestamps are RFC3339Nano and all mutating requests accept a
caller supplied timestamp so deterministic scenarios need no wall-clock sleeps.

### Cancelling a termination

`POST /v1/instances/{id}/cancel-terminate` with
`{"generation":1,"at":"..."}` revokes a termination that was triggered by
mistake, provided the cancel timestamp is strictly before the instance's
grace deadline and the instance is still `terminating` (the container is
alive). The instance returns to `running` and its termination/deadline stamps
are cleared; connections that were `draining` for that generation return to
`open` with their drain deadline cleared. Connections already `closed` by the
deadline (or closed explicitly) and instances already `stopped` are never
revived — cancelling after the deadline returns an error.

Cancelling does **not** immediately republish the endpoint: the readiness
verdict is invalidated and its success streak reset, so new connections keep
being rejected (`no published endpoint`) until fresh readiness observations
meet the configured success threshold again. The previously draining
connections stay restored regardless of that re-confirmation.

## Compatibility sample

`go run ./cmd/pulsebridge-v1 -out samples/v1/state.json` writes the real legacy
v1 checkpoint consumed by the current loader. The loader migrates it in memory;
the next successful save is v2.

