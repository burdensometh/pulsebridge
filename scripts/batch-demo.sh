#!/bin/sh
# End-to-end smoke test for the rolling-upgrade observation protocols:
#   - legacy POST /v1/observations (single observation, unchanged contract)
#   - new batch protocol with a durable token at /v1/observations/batch
#   - per-instance atomic commit, failure isolation, token replay, and
#     token deduplication after a server restart
set -eu
root="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
tmp="${TMPDIR:-/tmp}/pulsebridge-batch-demo-$$"
port="${PB_DEMO_PORT:-18091}"
base="http://127.0.0.1:${port}"
mkdir -p "$tmp"
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; rm -rf "$tmp"' EXIT INT TERM
go build -o "$tmp/pulsebridge" "$root/cmd/pulsebridge"

state="$tmp/state.json"
"$tmp/pulsebridge" -listen "127.0.0.1:${port}" -state "$state" >"$tmp/server.log" 2>&1 &
pid=$!
i=0
while ! curl -fsS "$base/healthz" >/dev/null 2>&1; do i=$((i+1)); [ "$i" -lt 100 ] || { cat "$tmp/server.log"; exit 1; }; sleep .05; done

curl -fsS -X POST "$base/v1/instances" -H 'content-type: application/json' \
  -d '{"id":"a","service":"svc","address":"127.0.0.1:19001","generation":1,"at":"2026-11-30T08:00:00Z"}' >/dev/null
curl -fsS -X POST "$base/v1/instances" -H 'content-type: application/json' \
  -d '{"id":"b","service":"svc","address":"127.0.0.1:19002","generation":1,"at":"2026-11-30T08:00:00Z"}' >/dev/null

# Batch 1 (canonical fields): a gets the full ready set; b gets two startup obs.
cat > "$tmp/b1.json" <<'JSON'
{
  "token": "demo-tok-1",
  "observations": [
    {"instance":"a","generation":1,"kind":"startup","sequence":1,"started_at":"2026-11-30T08:00:01Z","finished_at":"2026-11-30T08:00:01.1Z","success":true},
    {"instance":"a","generation":1,"kind":"startup","sequence":2,"started_at":"2026-11-30T08:00:02Z","finished_at":"2026-11-30T08:00:02.1Z","success":true},
    {"instance":"a","generation":1,"kind":"readiness","sequence":1,"started_at":"2026-11-30T08:00:03Z","finished_at":"2026-11-30T08:00:03.1Z","success":true},
    {"instance":"a","generation":1,"kind":"readiness","sequence":2,"started_at":"2026-11-30T08:00:04Z","finished_at":"2026-11-30T08:00:04.1Z","success":true},
    {"instance":"a","generation":1,"kind":"liveness","sequence":1,"started_at":"2026-11-30T08:00:05Z","finished_at":"2026-11-30T08:00:05.1Z","success":true},
    {"instance":"b","generation":1,"kind":"startup","sequence":1,"started_at":"2026-11-30T08:00:01Z","finished_at":"2026-11-30T08:00:01.1Z","success":true},
    {"instance":"b","generation":1,"kind":"startup","sequence":2,"started_at":"2026-11-30T08:00:02Z","finished_at":"2026-11-30T08:00:02.1Z","success":true}
  ]
}
JSON
code1=$(curl -s -o "$tmp/b1.resp" -w '%{http_code}' -X POST "$base/v1/observations/batch" -H 'content-type: application/json' --data @"$tmp/b1.json")
[ "$code1" = "200" ] || { cat "$tmp/b1.resp"; exit 1; }
grep -q '"outcome":"committed"' "$tmp/b1.resp"
curl -fsS "$base/v1/endpoints?service=svc" > "$tmp/eps1.json"
grep -q '"instance":"a"' "$tmp/eps1.json"
! grep -q '"instance":"b"' "$tmp/eps1.json"

# Batch 2 (alias fields, posted to the legacy path as a batch envelope):
# a's group is out-of-order and fails atomically (409); b's group commits.
cat > "$tmp/b2.json" <<'JSON'
{
  "batch_token": "demo-tok-2",
  "items": [
    {"instance":"a","generation":1,"kind":"readiness","sequence":1,"started_at":"2026-11-30T08:00:06Z","finished_at":"2026-11-30T08:00:06.1Z","success":true},
    {"instance":"b","generation":1,"kind":"readiness","sequence":1,"started_at":"2026-11-30T08:00:06Z","finished_at":"2026-11-30T08:00:06.1Z","success":true},
    {"instance":"b","generation":1,"kind":"readiness","sequence":2,"started_at":"2026-11-30T08:00:07Z","finished_at":"2026-11-30T08:00:07.1Z","success":true}
  ]
}
JSON
code2=$(curl -s -o "$tmp/b2.resp" -w '%{http_code}' -X POST "$base/v1/observations" -H 'content-type: application/json' --data @"$tmp/b2.json")
[ "$code2" = "200" ] || { cat "$tmp/b2.resp"; exit 1; }
grep -q '"outcome":"partial"' "$tmp/b2.resp"
grep -q '"status_code":409' "$tmp/b2.resp"
grep -q 'out-of-order' "$tmp/b2.resp"

# Same-token replay in the running process returns the identical result.
curl -fsS -X POST "$base/v1/observations/batch" -H 'content-type: application/json' --data @"$tmp/b2.json" > "$tmp/b2.replay1"
python3 - "$tmp/b2.resp" "$tmp/b2.replay1" <<'PY'
import json, sys
assert json.load(open(sys.argv[1])) == json.load(open(sys.argv[2]))
print("same-process token replay identical")
PY

# Legacy single observation keeps its exact Decision response shape.
codeL=$(curl -s -o "$tmp/legacy.resp" -w '%{http_code}' -X POST "$base/v1/observations" -H 'content-type: application/json' \
  -d '{"instance":"b","generation":1,"kind":"liveness","sequence":1,"started_at":"2026-11-30T08:00:08Z","finished_at":"2026-11-30T08:00:08.1Z","success":true}')
[ "$codeL" = "200" ]
python3 - "$tmp/legacy.resp" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
want = {"instance","generation","revision","eligible","reason","evaluated_at","probe_sequence","event_ordinal"}
assert set(d) == want, set(d) ^ want
assert d["instance"] == "b" and d["eligible"] is True and d["reason"] == "eligible", d
print("legacy single-observation contract intact:", d["reason"])
PY

# Restart with the same checkpoint: token dedup must still work and replay
# must return the original outcomes.
kill "$pid"; wait "$pid" 2>/dev/null || true
"$tmp/pulsebridge" -listen "127.0.0.1:${port}" -state "$state" >"$tmp/server2.log" 2>&1 &
pid=$!
i=0
while ! curl -fsS "$base/healthz" >/dev/null 2>&1; do i=$((i+1)); [ "$i" -lt 100 ] || { cat "$tmp/server2.log"; exit 1; }; sleep .05; done
grep -q 'demo-tok-1' "$state" && grep -q 'demo-tok-2' "$state"
curl -fsS -X POST "$base/v1/observations/batch" -H 'content-type: application/json' --data @"$tmp/b1.json" > "$tmp/b1.replay"
curl -fsS -X POST "$base/v1/observations/batch" -H 'content-type: application/json' --data @"$tmp/b2.json" > "$tmp/b2.replay2"
python3 - "$tmp/b1.resp" "$tmp/b1.replay" "$tmp/b2.resp" "$tmp/b2.replay2" <<'PY'
import json, sys
for orig, repl in ((sys.argv[1], sys.argv[2]), (sys.argv[3], sys.argv[4])):
    assert json.load(open(orig)) == json.load(open(repl)), "post-restart replay mismatch"
print("post-restart token replays return original results")
PY

echo "batch demo passed"
