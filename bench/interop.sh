#!/usr/bin/env bash
# Interop: chains the Go Collector and another implementation both ways, with a validating sink at
# the end, and checks every item arrives.
#   loadgen -> Go -> IMPL -> sink   (IMPL accepts what Go sends: gzip-compressed)
#   loadgen -> IMPL -> Go -> sink   (Go accepts what IMPL sends)
# MODE=http (default): the hop between Go and IMPL is OTLP/HTTP. MODE=grpc: it is OTLP/gRPC.
# COMPRESSION (gzip, zstd, snappy, lz4, ...) and ENCODING (proto, json) apply to every hop when set:
# the load generator's requests, both collectors' exporters (JSON only over OTLP/HTTP).
# usage: [MODE=grpc] [COMPRESSION=zstd] [ENCODING=json] interop.sh \
#          "<IMPL command using {LISTEN} {GRPC_LISTEN} {EXPORT} {PROTOCOL} {COMPRESSION} {ENCODING}>"
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
GO="${GO_COLLECTOR:-$ROOT/upstream/opentelemetry-collector/bin/otelcorecol_darwin_arm64}"
SINK="$ROOT/cpp/build/otl-sink"
LOADGEN="$ROOT/cpp/build/otl-loadgen"
IMPL_CMD="$1"
MODE="${MODE:-http}"
COMPRESSION="${COMPRESSION:-}"
ENCODING="${ENCODING:-proto}"
LG_EXTRA=()
[ -n "$COMPRESSION" ] && LG_EXTRA+=(--compression "$COMPRESSION")
[ "$ENCODING" = json ] && LG_EXTRA+=(--encoding json)
OUT=$(mktemp -d "${TMPDIR:-/tmp}/otel-interop.XXXXXXXX")
pids=()
cleanup() { for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
finish() {
  cleanup
  rm -f "$OUT/interop-traces.json" "$OUT/interop-metrics.json" "$OUT/interop-logs.json"
  rmdir "$OUT"
}
trap finish EXIT

wait_port() { for _ in $(seq 1 100); do nc -z 127.0.0.1 "$1" 2>/dev/null && return 0; sleep 0.1; done; echo "port $1 never opened"; return 1; }
# start_<x> HTTP_PORT GRPC_PORT NEXT_HTTP_PORT NEXT_GRPC_PORT EXPORT_PROTOCOL
start_go() {
  local cfg="$ROOT/bench/configs/go-collector.yaml" exp="http://127.0.0.1:$3"
  if [ "$5" = grpc ]; then cfg="$ROOT/bench/configs/go-collector-grpc-export.yaml"; exp="127.0.0.1:$4"; fi
  OTEL_LISTEN="127.0.0.1:$1" OTEL_GRPC_LISTEN="127.0.0.1:$2" OTEL_EXPORT="$exp" OTEL_COMPRESSION="${COMPRESSION:-gzip}" \
    OTEL_ENCODING="$ENCODING" \
    "$GO" --config "$cfg" 2>/dev/null & pids+=($!); wait_port "$1"; wait_port "$2"
}
start_impl() {
  local exp="http://127.0.0.1:$3"; [ "$5" = grpc ] && exp="127.0.0.1:$4"
  local c="${IMPL_CMD//\{LISTEN\}/127.0.0.1:$1}"; c="${c//\{GRPC_LISTEN\}/127.0.0.1:$2}"
  c="${c//\{EXPORT\}/$exp}"; c="${c//\{PROTOCOL\}/$5}"
  c="${c//\{COMPRESSION\}/${COMPRESSION:-none}}"; local enc="$ENCODING"; [ "$5" = grpc ] && enc=proto
  c="${c//\{ENCODING\}/$enc}"
  eval "exec $c" & pids+=($!); wait_port "$1"; wait_port "$2"
}

run_chain() {
  local name="$1" first="$2" second="$3"
  for port in 5399 4401 4402 4411 4412; do
    if nc -z 127.0.0.1 $port 2>/dev/null; then echo "  port $port is already in use; stop whatever is on it first"; return 1; fi
  done
  "$SINK" --listen 127.0.0.1:5399 --workers 4 >/dev/null 2>&1 & pids+=($!); wait_port 5399
  "start_$second" 4402 4412 5399 5399 http        # last hop: OTLP/HTTP into the sink
  "start_$first" 4401 4411 4402 4412 "$MODE"      # middle hop: the protocol under test
  local fail=0
  for sig in traces metrics logs; do
    "$LOADGEN" --target http://127.0.0.1:4401 --signal $sig --connections 8 --duration "${DURATION:-3}" --rate "${RATE:-0}" --items 100 --resources 3 "${LG_EXTRA[@]}" --json > "$OUT/interop-$sig.json" || fail=1
  done
  # Wait for batch timeouts and any export retries until the sink has everything or stops changing.
  # "Stops changing" must outlast the longest retry backoff (30 s): when the Go memory limiter
  # refuses a batch, the exporter may wait 5 s, 7.5 s, 11 s... before trying again.
  local stats prev="" same=0 waited=0
  for _ in $(seq 1 240); do
    stats=$(curl -s http://127.0.0.1:5399/stats)
    if python3 - "$stats" "$OUT" <<'PY'
import json, sys
s = json.loads(sys.argv[1])
want = {sig: json.load(open(f"{sys.argv[2]}/interop-{sig}.json"))["items"] for sig in ("traces", "metrics", "logs")}
sys.exit(0 if all(s[k] == v for k, v in want.items()) else 1)
PY
    then break; fi
    if [ "$stats" = "$prev" ]; then same=$((same+1)); [ $same -ge 70 ] && break; else same=0; fi
    prev="$stats"; sleep 0.5; waited=$((waited+1))
  done
  [ $waited -gt 20 ] && echo "  note $name: delivery took $((waited/2)) s after the load stopped (export retries)"
  for sig in traces metrics logs; do
    sent=$(python3 -c "import json;print(json.load(open('$OUT/interop-$sig.json'))['items'])")
    got=$(python3 -c "import json,sys;print(json.loads(sys.argv[1])['$sig'])" "$stats")
    if [ "$sent" -gt 0 ] && [ "$sent" = "$got" ]; then echo "  PASS $name $sig: sent=$sent received=$got"; else echo "  FAIL $name $sig: sent=$sent received=$got"; fail=1; fi
  done
  inv=$(python3 -c "import json,sys;print(json.loads(sys.argv[1])['invalid'])" "$stats")
  [ "$inv" = "0" ] && echo "  PASS $name: sink saw 0 invalid requests" || { echo "  FAIL $name: $inv invalid"; fail=1; }
  cleanup; pids=()
  return $fail
}

rc=0
run_chain "Go->impl ($MODE)" go impl || rc=1
run_chain "impl->Go ($MODE)" impl go || rc=1
exit $rc
