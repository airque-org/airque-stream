#!/usr/bin/env bash
# Checks that the running live environment keeps data in memory only.
# usage: deploy/check_live_env.sh preflight|canary [compose project]   (canary takes about 14 minutes)
set -euo pipefail
cd "$(dirname "$0")/.."
mode=${1:?usage: check_live_env.sh preflight|canary [project]} project=${2:-airque-live}
dc() { docker compose -p "$project" -f deploy/docker-compose.live.yml --profile tools "$@"; }
tool() { dc run --rm --no-deps -T tools "$@"; }
fail=0
bad() { echo "FAIL: $*"; fail=1; }
FLINK_TMPFS="/checkpoints /tmp /opt/flink/log"
KAFKA_TMPFS="/var/lib/kafka/data /tmp /opt/kafka/logs /etc/kafka/secrets /mnt/shared/config"
declare -A id

preflight() {
  [ "$(wc -l < /proc/swaps)" -le 1 ] && echo "ok: no swap" || bad "the host has swap"
  local service path anonymous ports
  for service in kafka jobmanager taskmanager; do
    id[$service]=$(dc ps -q "$service")
    [ -n "${id[$service]}" ] || { bad "$service is not running"; exit 1; }
    set -- $(docker inspect -f '{{.HostConfig.LogConfig.Type}} {{.HostConfig.Memory}} {{.HostConfig.MemorySwap}}{{range .HostConfig.Ulimits}} {{.Name}}={{.Hard}}{{end}}' "${id[$service]}")
    [ "$1" = none ] || bad "$service: log driver $1"
    [ "$2" != 0 ] && [ "$2" = "$3" ] || bad "$service: may use swap (memory $2, memory+swap $3)"
    [[ " $* " == *" core=0 "* ]] || bad "$service: core dumps allowed"
    anonymous=$(docker inspect -f '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{end}}{{end}}' "${id[$service]}" | grep -oE '\b[0-9a-f]{64}\b' || true)
    [ -z "$anonymous" ] || bad "$service: anonymous volume"
    local paths=$FLINK_TMPFS
    [ $service = kafka ] && paths=$KAFKA_TMPFS
    for path in $paths; do
      docker exec "${id[$service]}" awk -v p="$path" '$2 == p && $3 == "tmpfs" {found = 1} END {exit !found}' /proc/mounts ||
        bad "$service: $path is not in memory"
    done
    ports=$(docker port "${id[$service]}" | grep -v -- '-> 127\.0\.0\.1:' || true)
    [ -z "$ports" ] || bad "$service: port open beyond this host"
    echo "ok: $service checked (log driver, swap, core dumps, mounts, ports)"
  done
  tool python -m airque_stream.live_env || bad "topic settings"
}

# Prints which of the identity strings (one per line in $needles) a stream or a directory holds.
# The patterns go in through stdin, so they never appear in a command line.
needles=""
found_in_export() { docker export "$1" | LC_ALL=C grep -a -c -w -F -f <(echo "$needles") || true; }
found_in_dir() { echo "$needles" | docker exec -i "$1" sh -c "grep -r -a -l -w -F -f - $2 2>/dev/null | wc -l"; }

canary() {
  local began now service hits gone=""
  # A random aircraft, never one of the fixed sample identities: those are in the image's source.
  needles=$(tool python -c '
import random, secrets, string
word = lambda n: "".join(secrets.choice(string.ascii_uppercase) for _ in range(n))
print(secrets.token_hex(3)); print(word(3) + str(random.SystemRandom().randrange(1000, 9999))); print("ZZ-" + word(5))')
  echo "$needles" | tool python -c '
import json, sys, time
icao, callsign, registration = sys.stdin.read().split()
now = int(time.time() * 1000)
with open("/tmp/canary.jsonl", "w") as out:
    for i in range(50):
        out.write(json.dumps({"event_id": f"s{i:08d}", "schema_version": 1, "source": "synthetic",
            "license": "synthetic", "icao24": icao, "t_ms": now - 50_000 + i * 1000,
            "meta": {"type_code": "A320", "callsigns": [callsign], "registration": registration},
            "point": {"lat": 50.0333, "lon": round(8.56 + i * 0.00005, 6), "ground": True}}) + "\n")
from airque_stream import load_config, runs
from airque_stream.adapters.replay import read_lines
print("sent", runs.replay(load_config(), read_lines("/tmp/canary.jsonl"), "canary")["sent"], "canary records")'
  began=$(date +%s)
  sleep 10   # the job reads them and checkpoints
  hits=$(found_in_dir "${id[kafka]}" /var/lib/kafka/data)
  [ "$hits" -gt 0 ] && echo "ok 1: the search finds the identity in Kafka's memory ($hits files)" ||
    bad "1: not found in Kafka, the search proves nothing"
  for service in kafka jobmanager taskmanager; do
    hits=$(found_in_export "${id[$service]}")
    [ "$hits" = 0 ] && echo "ok 2: $service: not in the container filesystem" || bad "2: $service: identity on disk"
    local logs=/opt/flink/log
    [ $service = kafka ] && logs=/opt/kafka/logs
    hits=$(found_in_dir "${id[$service]}" "$logs")
    [ "$hits" = 0 ] && echo "ok 2: $service: not in the log directory" || bad "2: $service: identity in logs"
  done
  for service in kafka jobmanager taskmanager; do
    local others
    others=$(docker diff "${id[$service]}" | awk '{print $2}' | grep -vxE \
      '/app(/configs)?|/checkpoints|/opt|/opt/kafka(/config(/[^/]+\.(properties|yaml))?|/logs)?|/opt/flink(/conf(/config\.yaml)?|/log)?|/tmp' || true)
    [ -z "$others" ] && echo "ok 3: $service: only configuration files and mount points changed" ||
      bad "3: $service changed: $others"
  done
  echo "waiting for the data to expire (13 minutes from sending)"
  while now=$(($(date +%s) - began)); [ "$now" -lt 780 ]; do
    if [ -z "$gone" ] && [ "$(found_in_dir "${id[kafka]}" /var/lib/kafka/data)" = 0 ]; then
      gone=$now
      echo "no longer in Kafka's data $gone s after sending"
    fi
    sleep 15
  done
  hits=$(found_in_dir "${id[kafka]}" /var/lib/kafka/data)
  [ "$hits" = 0 ] && echo "ok 4: not in Kafka's data 13 minutes after sending (gone after at most ${gone:-780} s)" ||
    bad "4: still in Kafka's data after 13 minutes"
  [ "$(found_in_dir "${id[jobmanager]}" /checkpoints)" = 0 ] && echo "ok 4: not in the checkpoints either" ||
    bad "4: identity in a checkpoint"
  echo "Kafka tmpfs in use: $(docker exec "${id[kafka]}" du -sh /var/lib/kafka/data | cut -f1)"
}

preflight
case "$mode" in
  preflight) ;;
  canary) [ "$fail" = 0 ] && canary ;;
  *) echo "unknown mode $mode"; exit 2 ;;
esac
[ "$fail" = 0 ] && echo "LIVE ENV $mode PASS"
exit "$fail"
