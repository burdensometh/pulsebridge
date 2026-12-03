#!/bin/sh
set -eu
root="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
tmp="${TMPDIR:-/tmp}/pulsebridge-demo-$$"
mkdir -p "$tmp"
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; rm -rf "$tmp"' EXIT INT TERM
go build -o "$tmp/pulsebridge" "$root/cmd/pulsebridge"
"$tmp/pulsebridge" -listen 127.0.0.1:18080 -state "$tmp/state.json" >"$tmp/server.log" 2>&1 &
pid=$!
i=0
while ! curl -fsS http://127.0.0.1:18080/healthz >/dev/null 2>&1; do i=$((i+1)); [ "$i" -lt 100 ] || { cat "$tmp/server.log"; exit 1; }; sleep .05; done
base=2026-11-30T08:00:00Z
api=http://127.0.0.1:18080

# Configure two required named startup sub-checks: the HTTP listener and
# the local dependency warm-up. Each needs two consecutive successes.
curl -fsS -X PUT "$api/v1/startup-checks" -H 'content-type: application/json' -d '[
  {"name":"http","policy":{"period":"1s","timeout":"500ms","success_threshold":2,"failure_threshold":6}},
  {"name":"warmup","policy":{"period":"1s","timeout":"500ms","success_threshold":2,"failure_threshold":6}}
]' >"$tmp/checks.json"
echo "startup checks configured:"; cat "$tmp/checks.json"; echo

curl -fsS -X POST "$api/v1/instances" -H 'content-type: application/json' -d '{"id":"demo-1","service":"checkout","address":"127.0.0.1:19001","generation":1,"at":"'$base'"}' >/dev/null

# The two checks finish in either order: warmup is reported first here.
for seq in 1 2; do curl -fsS -X POST "$api/v1/observations" -H 'content-type: application/json' -d '{"instance":"demo-1","generation":1,"kind":"startup","name":"warmup","sequence":'$seq',"started_at":"2026-11-30T08:00:0'$seq'Z","finished_at":"2026-11-30T08:00:0'$seq'.1Z","success":true}' >/dev/null; done
# HTTP startup completes afterwards; the gate stays closed until both pass.
for seq in 1 2; do t=$((seq+2)); curl -fsS -X POST "$api/v1/observations" -H 'content-type: application/json' -d '{"instance":"demo-1","generation":1,"kind":"startup","name":"http","sequence":'$seq',"started_at":"2026-11-30T08:00:0'$t'Z","finished_at":"2026-11-30T08:00:0'$t'.1Z","success":true}' >/dev/null; done
for seq in 1 2; do t=$((seq+4)); curl -fsS -X POST "$api/v1/observations" -H 'content-type: application/json' -d '{"instance":"demo-1","generation":1,"kind":"readiness","sequence":'$seq',"started_at":"2026-11-30T08:00:0'$t'Z","finished_at":"2026-11-30T08:00:0'$t'.1Z","success":true}' >/dev/null; done
curl -fsS -X POST "$api/v1/observations" -H 'content-type: application/json' -d '{"instance":"demo-1","generation":1,"kind":"liveness","sequence":1,"started_at":"2026-11-30T08:00:07Z","finished_at":"2026-11-30T08:00:07.1Z","success":true}' >/dev/null

# All required sub-checks reached threshold -> the endpoint is published.
curl -fsS "$api/v1/endpoints?service=checkout" >"$tmp/endpoints.json"
echo "published endpoints:"; cat "$tmp/endpoints.json"; echo
grep -q '"id":"checkout/demo-1"' "$tmp/endpoints.json"
grep -q '"published":true' "$tmp/endpoints.json"

curl -fsS -X POST "$api/v1/traffic/conn-1/open" -H 'content-type: application/json' -d '{"service":"checkout","at":"2026-11-30T08:00:08Z"}' >/dev/null
curl -fsS -X POST "$api/v1/instances/demo-1/terminate" -H 'content-type: application/json' -d '{"generation":1,"at":"2026-11-30T08:00:09Z","grace":"5s"}' >/dev/null
curl -fsS -X POST "$api/v1/advance" -H 'content-type: application/json' -d '{"at":"2026-11-30T08:00:14Z"}' >/dev/null
curl -fsS "$api/v1/snapshot?at=2026-11-30T08:00:14Z"
