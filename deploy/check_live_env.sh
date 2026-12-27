#!/usr/bin/env bash
# Checks that the running live environment keeps data in memory only.
# usage: deploy/check_live_env.sh preflight|canary [compose project]   (canary takes about 14 minutes)
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
. deploy/out_dir.sh "${AIRQUE_LIVE_OUT_DIR:-out-live}"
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
    anonymous=$(docker inspect -f '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{end}}{{end}}' "${id[$service]}")
    anonymous=$(grep -oE '\b[0-9a-f]{64}\b' <<<"$anonymous" || true)
    [ -z "$anonymous" ] || bad "$service: anonymous volume"
    local paths=$FLINK_TMPFS
    [ $service = kafka ] && paths=$KAFKA_TMPFS
    for path in $paths; do
      docker exec "${id[$service]}" awk -v p="$path" '$2 == p && $3 == "tmpfs" {found = 1} END {exit !found}' /proc/mounts ||
        bad "$service: $path is not in memory"
    done
    ports=$(docker port "${id[$service]}")
    ports=$(grep -v -- '-> 127\.0\.0\.1:' <<<"$ports" || true)
    [ -z "$ports" ] || bad "$service: port open beyond this host"
    echo "ok: $service checked (log driver, swap, core dumps, mounts, ports)"
  done
  tool python -m airque_stream.live_env || bad "topic settings"
}

# A search says nothing unless it ran to the end: every error is a FAIL, never "not found".
# The patterns go in through stdin, so they never appear in a command line.
needles=""
control="root:x:0:0"   # in /etc/passwd of every image: the export search has to find it

check_export() {  # container, name
  local out
  out=$(set +e
    docker export "$1" | LC_ALL=C grep -a -o -w -F -f <(printf '%s\n%s\n' "$control" "$needles")
    echo "rc=${PIPESTATUS[*]}")
  if [ "${out##*$'\n'}" != "rc=0 0" ]; then
    bad "2: $2: the search of the container filesystem did not work (${out##*$'\n'}, export and grep)"
  elif grep -q -v -x -e "$control" -e "rc=0 0" <<<"$out"; then
    bad "2: $2: identity on disk"
  else echo "ok 2: $2: not in the container filesystem (control string found)"; fi
}

search_dir() {  # container, directory: prints how many files hold the identity; fails on any error
  local out attempt
  for attempt in 1 2 3; do   # a file can vanish under grep while Kafka deletes a segment
    out=$(echo "$needles" | docker exec -i "$1" sh -c \
      'test -d "$0" || { echo "no directory $0"; exit; }; grep -r -a -l -w -F -f - "$0"; echo "rc=$?"' "$2" 2>&1) || true
    if [[ ${out##*$'\n'} == rc=[01] ]] && ! grep -q -v -e "^$2/" -e '^rc=[01]$' <<<"$out"; then
      grep -c "^$2/" <<<"$out" || true
      return 0
    fi
    sleep 1
  done
  echo "search of $2 failed: $out" >&2
  return 1
}

check_dir() {  # container, directory, label, expected: absent or present
  local hits
  if ! hits=$(search_dir "$1" "$2"); then bad "$3: could not search $2"
  elif [ "$4" = absent ]; then
    [ "$hits" = 0 ] && echo "ok $3: not in $2" || bad "$3: identity in $2"
  else
    [ "$hits" -gt 0 ] && echo "ok $3: found in $2 ($hits files), so the search works" ||
      bad "$3: not found in $2, the search proves nothing"
  fi
}

completed() {
  dc exec -T jobmanager sh -c 'curl -sf localhost:8081/jobs/$(flink list -m jobmanager:8081 2>/dev/null |
    awk "/airque-stream-etl/ {print \$4}")/checkpoints' | grep -oE '"completed":[0-9]+' | head -1 | cut -d: -f2
}
new_checkpoint() {  # one that began after this call: the second to complete from now
  local from now i
  from=$(completed) && [ -n "$from" ] || return 1
  for i in $(seq 40); do
    sleep 3
    now=$(completed) && [ "${now:-0}" -ge $((from + 2)) ] && return 0
  done
  return 1
}
running() { docker inspect -f '{{.State.Running}} {{.State.StartedAt}}' "${id[kafka]}" "${id[jobmanager]}"; }
checkpoint_size() { echo "checkpoints tmpfs in use: $(docker exec "${id[jobmanager]}" du -sh /checkpoints | cut -f1)"; }

canary() {
  local began now service hits run icao before gone=""
  # A random aircraft, never one of the fixed sample identities: those are in the image's source.
  needles=$(tool python -c '
import random, secrets, string
word = lambda n: "".join(secrets.choice(string.ascii_uppercase) for _ in range(n))
print(secrets.token_hex(3)); print(word(3) + str(random.SystemRandom().randrange(1000, 9999))); print("ZZ-" + word(5))')
  run=canary-$(date +%s) icao=${needles%%$'\n'*}
  # No "end" yet: the job must still hold the last points, or the checkpoint search shows nothing.
  { echo "$run"; echo "$needles"; } | tool python -c '
import json, sys, time
run_id, icao, callsign, registration = sys.stdin.read().split()
now = int(time.time() * 1000)
with open("/tmp/canary.jsonl", "w") as out:
    for i in range(50):
        out.write(json.dumps({"event_id": f"s{i:08d}", "schema_version": 1, "source": "synthetic",
            "license": "synthetic", "icao24": icao, "t_ms": now - 50_000 + i * 1000,
            "meta": {"type_code": "A320", "callsigns": [callsign], "registration": registration},
            "point": {"lat": 50.0333, "lon": round(8.56 + i * 0.00005, 6), "ground": True}}) + "\n")
from airque_stream import kafka_io, load_config
from airque_stream.adapters.replay import read_lines, stamp
cfg = load_config()
messages = [(key, line) for key, line, _ in stamp(read_lines("/tmp/canary.jsonl"), run_id)]
print("sent", kafka_io.produce(cfg.kafka.bootstrap, cfg.topic("raw"), messages), "canary records")'
  sleep 5
  check_dir "${id[kafka]}" /var/lib/kafka/data 1 present
  new_checkpoint || bad "no new checkpoint"
  check_dir "${id[jobmanager]}" /checkpoints "1 (before end)" present
  checkpoint_size
  for service in kafka jobmanager taskmanager; do
    check_export "${id[$service]}" "$service"
    local logs=/opt/flink/log
    [ $service = kafka ] && logs=/opt/kafka/logs
    check_dir "${id[$service]}" "$logs" "2: $service" absent
  done
  for service in kafka jobmanager taskmanager; do
    local others changes
    changes=$(docker diff "${id[$service]}") || { bad "3: $service: docker diff failed"; continue; }
    others=$(awk '{print $2}' <<<"$changes" | grep -vxE \
      '/app(/configs)?|/checkpoints|/opt|/opt/kafka(/config(/[^/]+\.(properties|yaml))?|/logs)?|/opt/flink(/conf(/config\.yaml)?|/log)?|/tmp' || true)
    [ -z "$others" ] && echo "ok 3: $service: only configuration files and mount points changed" ||
      bad "3: $service changed: $others"
  done
  echo "$run $icao" | tool python -c '
import sys
from airque_stream import kafka_io, load_config, runs
run_id, icao = sys.stdin.read().split()
cfg = load_config()
kafka_io.produce(cfg.kafka.bootstrap, cfg.topic("raw"), runs.end_messages(run_id, [{"icao24": icao}]))'
  began=$(date +%s) before=$(running)   # "end" makes the job write the last points: count from here
  new_checkpoint || bad "no new checkpoint"
  check_dir "${id[jobmanager]}" /checkpoints "4 (after end)" absent
  echo "waiting for the data to expire (13 minutes from the last send)"
  while now=$(($(date +%s) - began)); [ "$now" -lt 780 ]; do
    if [ -z "$gone" ]; then
      hits=$(search_dir "${id[kafka]}" /var/lib/kafka/data) || { bad "4: could not search Kafka while waiting"; break; }
      [ "$hits" != 0 ] || { gone=$now; echo "no longer in Kafka's data $gone s after the last send"; }
    fi
    sleep 15
  done
  # A restarted container has lost its memory, which would look like deletion.
  [ "$(running)" = "$before" ] && [[ $before != *false* ]] || bad "4: a container stopped or restarted while waiting"
  check_dir "${id[kafka]}" /var/lib/kafka/data "4 (13 minutes, gone after at most ${gone:-780} s)" absent
  echo "Kafka tmpfs in use: $(docker exec "${id[kafka]}" du -sh /var/lib/kafka/data | cut -f1)"
}

[ "${BASH_SOURCE[0]}" = "$0" ] || return 0   # sourced: only the functions, to test them
preflight
case "$mode" in
  preflight) ;;
  canary) [ "$fail" = 0 ] && canary ;;
  *) echo "unknown mode $mode"; exit 2 ;;
esac
[ "$fail" = 0 ] && echo "LIVE ENV $mode PASS"
exit "$fail"
