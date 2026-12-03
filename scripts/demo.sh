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
curl -fsS -X POST http://127.0.0.1:18080/v1/instances -H 'content-type: application/json' -d '{"id":"demo-1","service":"checkout","address":"127.0.0.1:19001","generation":1,"at":"'$base'"}' >/dev/null
for seq in 1 2; do curl -fsS -X POST http://127.0.0.1:18080/v1/observations -H 'content-type: application/json' -d '{"instance":"demo-1","generation":1,"kind":"startup","sequence":'$seq',"started_at":"2026-11-30T08:00:0'$seq'Z","finished_at":"2026-11-30T08:00:0'$seq'.1Z","success":true}' >/dev/null; done
for seq in 1 2; do curl -fsS -X POST http://127.0.0.1:18080/v1/observations -H 'content-type: application/json' -d '{"instance":"demo-1","generation":1,"kind":"readiness","sequence":'$seq',"started_at":"2026-11-30T08:00:0'$((seq+2))'Z","finished_at":"2026-11-30T08:00:0'$((seq+2))'.1Z","success":true}' >/dev/null; done
curl -fsS -X POST http://127.0.0.1:18080/v1/observations -H 'content-type: application/json' -d '{"instance":"demo-1","generation":1,"kind":"liveness","sequence":1,"started_at":"2026-11-30T08:00:05Z","finished_at":"2026-11-30T08:00:05.1Z","success":true}' >/dev/null
curl -fsS -X POST http://127.0.0.1:18080/v1/traffic/conn-1/open -H 'content-type: application/json' -d '{"service":"checkout","at":"2026-11-30T08:00:06Z"}' >/dev/null
curl -fsS -X POST http://127.0.0.1:18080/v1/instances/demo-1/terminate -H 'content-type: application/json' -d '{"generation":1,"at":"2026-11-30T08:00:07Z","grace":"5s"}' >/dev/null
curl -fsS -X POST http://127.0.0.1:18080/v1/advance -H 'content-type: application/json' -d '{"at":"2026-11-30T08:00:12Z"}' >/dev/null
curl -fsS 'http://127.0.0.1:18080/v1/snapshot?at=2026-11-30T08:00:12Z'
echo
echo "== watch cursor=0 before compaction: all endpoint revisions in order =="
curl -fsS 'http://127.0.0.1:18080/v1/watch?cursor=0'
echo
echo "== compact through revision 6 (revs 1-6 dropped; rev7 withdraw retained) =="
curl -fsS -X POST http://127.0.0.1:18080/v1/compact -H 'content-type: application/json' -d '{"through":6}'
echo
echo "== stale observer cursor=0 (< floor 6): recomputable snapshot + new cursor =="
curl -fsS 'http://127.0.0.1:18080/v1/watch?cursor=0'
echo
echo "== valid floor cursor=6: only the later revision (rev7) =="
curl -fsS 'http://127.0.0.1:18080/v1/watch?cursor=6'
echo
echo "== restart server from the same checkpoint =="
kill "$pid" 2>/dev/null || true
wait "$pid" 2>/dev/null || true
"$tmp/pulsebridge" -listen 127.0.0.1:18080 -state "$tmp/state.json" >"$tmp/server2.log" 2>&1 &
pid=$!
i=0
while ! curl -fsS http://127.0.0.1:18080/healthz >/dev/null 2>&1; do i=$((i+1)); [ "$i" -lt 100 ] || { cat "$tmp/server2.log"; exit 1; }; sleep .05; done
echo "== after restart, floor must not regress: cursor=0 still resyncs at floor 6 =="
curl -fsS 'http://127.0.0.1:18080/v1/watch?cursor=0'
echo

