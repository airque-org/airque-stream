#!/usr/bin/env bash
# Kill the taskmanager twice during a replay; the output must still equal run_local, record by record.
# usage: tests/e2e/recovery.sh replay|live [flushes per aircraft]     (from anywhere; needs Docker)
set -euo pipefail
cd "$(dirname "$0")/../.."
mode=${1:?usage: recovery.sh replay|live [flushes]} flushes=${2:-0}
out=$PWD/out-recovery/$mode-$flushes-$(date -u +%Y%m%dT%H%M%SZ)
. deploy/out_dir.sh "$out"
if [ "$mode" = live ]; then
  export AIRQUE_LIVE_KAFKA_PORT=${AIRQUE_LIVE_KAFKA_PORT:-29095} AIRQUE_LIVE_UI_PORT=${AIRQUE_LIVE_UI_PORT:-8085}
  export AIRQUE_LIVE_OUT_DIR=$out
  file=deploy/docker-compose.live.yml app=tools prefix=live profile=tools
else
  export AIRQUE_KAFKA_PORT=${AIRQUE_KAFKA_PORT:-29094} AIRQUE_UI_PORT=${AIRQUE_UI_PORT:-8084}
  export AIRQUE_OUT_DIR=$out
  file=deploy/docker-compose.yml app=demo prefix=adsb profile=demo
fi
project=airque-recovery-$mode-$flushes
[ "$mode" = replay ] && [ "$flushes" = 0 ] && project=airque-recovery
dc() { docker compose -p "$project" -f "$file" --profile "$profile" "$@"; }
tool() { dc run --rm --no-deps -T "$app" "$@"; }
trap 'dc down >/dev/null 2>&1' EXIT   # never -v

dc up -d kafka jobmanager taskmanager >/dev/null
dc run --rm -T submit | tail -1
state_count() {
  dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
    --topic "$prefix.state.v1" | awk -F: '{n += $3} END {print n}'
}
replay() { tool airque-stream replay --load --load-flushes "$flushes" "$@"; }

echo "== control run, nothing killed"
replay
tool airque-stream verify --timeout 300 | tee "$out/control.txt"
base=$(state_count)
echo "== replay at 2500 records/s, taskmanager killed twice"
replay --rate 2500 &
producer=$!
# Watches the state topic from inside the network and says when to kill: at 8000 and 20000 new records.
watch='
import sys, time
from airque_stream import kafka_io
def total():
    return sum(kafka_io.end_offsets("kafka:9092", sys.argv[1]).values())
base, deadline = int(sys.argv[2]), time.time() + 120
for threshold in (8000, 20000):
    while total() - base <= threshold:
        assert time.time() < deadline, "output stopped growing"
        time.sleep(0.1)
    print(total() - base, flush=True)
'
kills=()
while read -r seen; do
  taskmanager=$(dc ps -q taskmanager)
  [ "$mode" != live ] || echo "checkpoints tmpfs in use: $(dc exec -T jobmanager du -sh /checkpoints </dev/null | cut -f1)"
  docker kill "$taskmanager" >/dev/null
  docker start "$taskmanager" >/dev/null
  kills+=("$seen")
  echo "killed the taskmanager with $seen new state records"
done < <(tool python -u -c "$watch" "$prefix.state.v1" "$base")
wait "$producer"
tool airque-stream verify --timeout 300 | tee "$out/killed.txt"

job=$(dc exec -T jobmanager flink list -m jobmanager:8081 2>/dev/null | awk '/airque-stream-etl/ {print $4}')
restored=$(dc exec -T jobmanager curl -s "localhost:8081/jobs/$job/checkpoints" |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["counts"]["restored"])')
[ "$mode" = live ] && echo "kafka tmpfs in use: $(dc exec -T kafka du -sh /var/lib/kafka/data | cut -f1)"
fail=0
echo "checkpoints restored: $restored; state records in the control run: $base; at the kills: ${kills[*]}"
[ "$restored" -ge 2 ] || { echo "FAIL: fewer than 2 restores"; fail=1; }
[ "${#kills[@]}" = 2 ] || { echo "FAIL: not killed twice"; fail=1; }
for seen in "${kills[@]}"; do
  [ "$seen" -lt "$base" ] || { echo "FAIL: the output was already complete at a kill"; fail=1; }
done
grep -q "same result as an earlier run of this input : True" "$out/killed.txt" ||
  { echo "FAIL: result differs from the control run"; fail=1; }
grep "duplicates removed" "$out/killed.txt"
[ "$fail" = 0 ] && echo "RECOVERY PASS ($mode, flushes per aircraft: $flushes)"
exit "$fail"
