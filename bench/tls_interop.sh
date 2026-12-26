#!/usr/bin/env bash
# TLS interop: our exporters (OTLP/HTTP over https, OTLP/gRPC over TLS) into the Go Collector with
# TLS-enabled receivers, verified against a throwaway CA. Also checks that a collector which does not
# trust the CA delivers nothing and says why.
# usage: tls_interop.sh "<IMPL binary and args before --config>"
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
GO="${GO_COLLECTOR:-$ROOT/upstream/opentelemetry-collector/bin/otelcorecol_darwin_arm64}"
SINK="$ROOT/cpp/build/otl-sink"
LOADGEN="$ROOT/cpp/build/otl-loadgen"
OPENSSL="$(brew --prefix openssl@3 2>/dev/null)/bin/openssl"; [ -x "$OPENSSL" ] || OPENSSL=openssl
IMPL="$1"
D="$(mktemp -d)"
pids=()
cleanup() { for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; rm -rf "$D"; }
trap cleanup EXIT
wait_port() { for _ in $(seq 1 100); do nc -z 127.0.0.1 "$1" 2>/dev/null && return 0; sleep 0.1; done; echo "port $1 never opened"; return 1; }

# A CA and a server certificate for 127.0.0.1 / localhost.
"$OPENSSL" req -x509 -newkey rsa:2048 -nodes -keyout "$D/ca.key" -out "$D/ca.pem" -days 2 -subj "/CN=otel-lite test CA" 2>/dev/null
"$OPENSSL" req -newkey rsa:2048 -nodes -keyout "$D/server.key" -out "$D/server.csr" -subj "/CN=localhost" 2>/dev/null
printf "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n" > "$D/ext.cnf"
"$OPENSSL" x509 -req -in "$D/server.csr" -CA "$D/ca.pem" -CAkey "$D/ca.key" -CAcreateserial -out "$D/server.pem" -days 2 -extfile "$D/ext.cnf" 2>/dev/null

cat > "$D/go.yaml" <<YAML
receivers:
  otlp:
    protocols:
      http:
        endpoint: 127.0.0.1:4502
        tls: {cert_file: $D/server.pem, key_file: $D/server.key}
      grpc:
        endpoint: 127.0.0.1:4512
        tls: {cert_file: $D/server.pem, key_file: $D/server.key}
processors:
  batch:
exporters:
  otlp_http:
    endpoint: http://127.0.0.1:5499
    compression: none
service:
  telemetry: {metrics: {level: none}, logs: {level: warn}}
  pipelines:
    traces: {receivers: [otlp], processors: [batch], exporters: [otlp_http]}
    logs: {receivers: [otlp], processors: [batch], exporters: [otlp_http]}
YAML
impl_config() {  # $1 = extra tls settings
cat <<YAML
receivers:
  otlp:
    protocols:
      http:
        endpoint: 127.0.0.1:4501
processors:
  batch:
    timeout: 50ms
exporters:
  otlp_http/tls:
    endpoint: https://localhost:4502
    tls: {$1}
    retry_on_failure: {enabled: false}
  otlp_grpc/tls:
    endpoint: 127.0.0.1:4512
    tls: {$1}
    retry_on_failure: {enabled: false}
service:
  pipelines:
    traces: {receivers: [otlp], processors: [batch], exporters: [otlp_http/tls]}
    logs: {receivers: [otlp], processors: [batch], exporters: [otlp_grpc/tls]}
YAML
}

"$SINK" --listen 127.0.0.1:5499 --workers 2 >/dev/null 2>&1 & pids+=($!); wait_port 5499
"$GO" --config "$D/go.yaml" 2>"$D/go.log" & pids+=($!); wait_port 4502; wait_port 4512
rc=0
run() {  # $1 name, $2 tls settings, $3 expect delivered (yes/no)
  impl_config "$2" > "$D/impl.yaml"
  curl -s -X POST http://127.0.0.1:5499/reset >/dev/null
  eval "exec $IMPL --config $D/impl.yaml" 2>"$D/impl.log" & local p=$!; wait_port 4501
  "$LOADGEN" --target http://127.0.0.1:4501 --signal traces --connections 4 --duration 1 --rate "${RATE:-0}" --items 100 --json > "$D/t.json" 2>/dev/null || rc=1
  "$LOADGEN" --target http://127.0.0.1:4501 --signal logs --connections 4 --duration 1 --rate "${RATE:-0}" --items 100 --json > "$D/l.json" 2>/dev/null || rc=1
  sleep 2; kill $p; wait $p 2>/dev/null || true
  local st; st=$(curl -s http://127.0.0.1:5499/stats)
  python3 - "$1" "$3" "$st" "$D" <<'PY' || rc=1
import json, sys
name, expect, st, d = sys.argv[1], sys.argv[2], json.loads(sys.argv[3]), sys.argv[4]
sent = {s: json.load(open(f"{d}/{f}.json"))["items"] for s, f in (("traces", "t"), ("logs", "l"))}
ok = True
for s, label in (("traces", "OTLP/HTTP over https"), ("logs", "OTLP/gRPC over TLS")):
    good = sent[s] > 0 and st[s] == (sent[s] if expect == "yes" else 0) and st["invalid"] == 0
    ok &= good
    print(f"  {'PASS' if good else 'FAIL'} {name}: {label}: sent={sent[s]} delivered={st[s]}")
sys.exit(0 if ok else 1)
PY
  if [ "$3" = no ]; then
    if grep -qiE 'certificate|verif|trust|SSL' "$D/impl.log"; then echo "  PASS $1: the failure names the certificate problem: $(grep -oiE '[^:]*(certificate|verif|trust)[^.]*' "$D/impl.log" | head -1 | cut -c1-110)"; else echo "  FAIL $1: no certificate error in the log"; rc=1; fi
  fi
}
run "trusted CA (ca_file)" "ca_file: $D/ca.pem" yes
run "insecure_skip_verify" "insecure_skip_verify: true" yes
run "CA not trusted" "" no
exit $rc
