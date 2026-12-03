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
`POST /v1/instances/{id}/terminate`, `GET /v1/endpoints`,
`POST /v1/traffic/{id}/open`, `GET /v1/services` and
`POST /v1/services/{service}/policy` expose the main flows. `GET /v1/snapshot`
returns a single comparable view of instances, probe status, endpoint ownership
and connections. All timestamps are RFC3339Nano and all mutating requests accept
a caller supplied timestamp so deterministic scenarios need no wall-clock sleeps.

## Service health threshold

A service publishes endpoints only while at least `min_healthy` of its current
instance generations are individually eligible. Every endpoint of the service is
reconciled in one atomic step:

- An individually eligible instance is published only when the service-wide
  count reaches the threshold. A lone eligible instance stays known to the
  catalog but unpublished with reason `insufficient_healthy_instances`.
- When the threshold is reached, all eligible endpoints publish together.
- When the service drops below the threshold, no new connections are accepted,
  but connections already open keep their original state and drain on their
  original termination deadline.
- Superseded generations are never counted as additional healthy instances, so
  exchanging old and new generations of the same instance cannot produce a
  false dip below the threshold.
- Publication and service policies are persisted. After a restart, endpoints
  resume exactly as committed and reopening follows the committed decisions.

`POST /v1/services/{service}/policy` sets the threshold
(`{"min_healthy": 2, "at": "..."}`); `GET /v1/services` reports the current
healthy and published counts per service. Services without a policy use the
historical single-instance default.

## Compatibility sample

`go run ./cmd/pulsebridge-v1 -out samples/v1/state.json` writes the real legacy
v1 checkpoint consumed by the current loader. The loader migrates it in memory;
the next successful save is v2.

