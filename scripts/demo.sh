#!/usr/bin/env bash
# The demo shown in the README: start 3 nodes, write, kill -9 the leader, read the data back, restart the node.
# Needs: java 25 and the jar built (./mvnw -B package -DskipTests).
set -euo pipefail
cd "$(dirname "$0")/.."

JAR=$PWD/raftkv-core/target/raftkv.jar
DATA=$(mktemp -d)
export RAFTKV_CLUSTER=1=localhost:7001,2=localhost:7002,3=localhost:7003
declare -A PIDS

raftkv() { java --sun-misc-unsafe-memory-access=allow -jar "$JAR" "$@" 2>/dev/null; }
start() {
  java --sun-misc-unsafe-memory-access=allow -jar "$JAR" server --id "$1" --cluster "$RAFTKV_CLUSTER" \
    --data-dir "$DATA/n$1" >"$DATA/n$1.log" 2>&1 &
  PIDS[$1]=$!
}
leader() { raftkv status | awk '$3 == "LEADER" { print $1; exit }'; }
wait_leader() {  # wait_leader [id-to-avoid]
  for _ in $(seq 1 60); do
    local l; l=$(leader || true)
    if [ -n "$l" ] && [ "$l" != "${1:-}" ]; then echo "$l"; return 0; fi
    sleep 0.3
  done
  echo "no leader elected" >&2; return 1
}
say() { printf '\n# %s\n' "$*"; }
run() { printf '$ %s\n' "$*"; eval "$*"; }
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; rm -rf "$DATA"; }
trap cleanup EXIT

say "Three RaftKV nodes, each its own process with its own write-ahead log"
for id in 1 2 3; do start $id; done
L=$(wait_leader)
run "raftkv status | cut -c1-73"
run "raftkv put city Munich"
run "raftkv put lang Java"

say "Kill the leader (node $L) with no warning"
printf '$ kill -9 <node %s>\n' "$L"
kill -9 "${PIDS[$L]}"; wait "${PIDS[$L]}" 2>/dev/null || true
N=$(wait_leader "$L")
run "raftkv status | cut -c1-73"

say "Node $N took over. Every acknowledged write is still there, and writes continue"
run "raftkv get city"
run "raftkv get lang"
run "raftkv put after-crash yes"

say "Restart node $L: it recovers from its log and catches up"
start "$L"
for _ in $(seq 1 60); do
  [ "$(raftkv status | awk '{ if (NR > 1) print $8 }' | sort -u | wc -l)" = 1 ] && [ "$(raftkv status | grep -c DOWN || true)" = 0 ] && break
  sleep 0.3
done
run "raftkv status | cut -c1-73"
