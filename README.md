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

## Named startup sub-checks

Service startup can depend on several independent prerequisites that finish in
any order — for example the HTTP listener becoming ready (`http`) and a local
dependency warming its caches (`warmup`). Startup is modeled as a conjunction of
**named startup sub-checks**. Each check has its own threshold policy (consecutive
successful observations before it is healthy); readiness is unlocked only after
*every required* configured check has reached its threshold under its current
configuration. Until then the qualification decision stays `startup_pending` and
the publisher never marks the endpoint published — a newly added or not-yet-satisfied
check therefore cannot publish on a half-configured set.

Configure the complete set atomically with `PUT /v1/startup-checks` (a bare JSON
array, or `{"at": "...", "checks": [...]}`; `POST` is accepted as an alias). Each
check carries a `name` and a `policy`; durations accept Go strings (`"500ms"`) or
nanosecond numbers. `GET /v1/startup-checks` lists the active configuration;
`PUT /v1/startup-checks/{name}` upserts one check, `DELETE /v1/startup-checks/{name}`
removes it, and `GET /v1/startup-checks/{name}` reads one. The same routes are
available under `/v1/startup-config` and `/v1/startup`.

```sh
curl -X PUT http://127.0.0.1:8080/v1/startup-checks -H 'content-type: application/json' -d '[
  {"name":"http",   "policy":{"period":"1s","timeout":"500ms","success_threshold":2,"failure_threshold":6}},
  {"name":"warmup", "policy":{"period":"1s","timeout":"500ms","success_threshold":2,"failure_threshold":6}}
]'
```

Startup observations name their check via the `name` field of the existing
observations endpoint (sequence numbers are ordered per check):

```sh
curl -X POST http://127.0.0.1:8080/v1/observations -H 'content-type: application/json' -d '{
  "instance":"demo-1","generation":1,"kind":"startup","name":"warmup","sequence":1,
  "started_at":"2026-11-30T08:00:01Z","finished_at":"2026-11-30T08:00:01.1Z","success":true}'
```

Every configuration is fingerprinted from its effective policy. Replacing a check
whose fingerprint changed resets **that check's** consecutive successes and healthy
state (old successes no longer count toward the new threshold); checks whose
configuration is unchanged retain their accumulated results. A configuration change
immediately re-evaluates every instance and withdraws any endpoint whose startup
conjunction no longer holds; the new gate reopens only after the changed check
re-accumulates its threshold. Configuration and per-check runtime state are part
of the v2 checkpoint, so the invariant survives restart. Observations with
`kind:"startup"` and no `name` keep driving the legacy single startup gate when no
named checks are configured.

## Compatibility sample

`go run ./cmd/pulsebridge-v1 -out samples/v1/state.json` writes the real legacy
v1 checkpoint consumed by the current loader. The loader migrates it in memory;
the next successful save is v2.

