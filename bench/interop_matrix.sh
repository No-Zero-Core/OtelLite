#!/usr/bin/env bash
# Runs interop.sh (both directions, all signals, against the Go Collector) for every protocol,
# encoding and compression combination, and prints one line per combination.
# usage: interop_matrix.sh "<IMPL command using {LISTEN} {GRPC_LISTEN} {EXPORT} {PROTOCOL} {COMPRESSION} {ENCODING}>"
set -uo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
IMPL="$1"
COMBOS=(
  "http proto gzip" "http proto zstd" "http proto snappy" "http proto x-snappy-framed" "http proto lz4" "http proto zlib"
  "http json none" "http json gzip" "http json zstd" "http json snappy" "http json lz4"
  "grpc proto none" "grpc proto gzip" "grpc proto zstd" "grpc proto snappy"
)
total_pass=0
total_fail=0
for combo in "${COMBOS[@]}"; do
  read -r mode encoding compression <<<"$combo"
  status=0
  out=$(MODE=$mode ENCODING=$encoding COMPRESSION=$compression "$DIR/interop.sh" "$IMPL" 2>&1) || status=$?
  p=$(grep -c '  PASS' <<<"$out")
  f=$(grep -c '  FAIL' <<<"$out")
  # Each direction must report three signal checks and one validation check.
  if (( status != 0 || p + f != 8 )); then
    echo "  Incomplete or unsuccessful run (exit $status, $p pass, $f fail)" >&2
    if (( f == 0 )); then f=1; fi
  fi
  total_pass=$((total_pass + p))
  total_fail=$((total_fail + f))
  printf '%-5s %-6s %-16s %d pass, %d fail %s\n' "$mode" "$encoding" "$compression" "$p" "$f" \
    "$(grep -E '^  note' <<<"$out" | sed 's/^  note //' | tr '\n' ' ')"
  grep -E '  FAIL' <<<"$out" | head -4
  [ "$p" -eq 0 ] && grep -vE '^  PASS' <<<"$out" | head -6
done
echo "TOTAL: $total_pass pass, $total_fail fail"
[ "$total_fail" -eq 0 ] && [ "$total_pass" -eq "$((8 * ${#COMBOS[@]}))" ]
