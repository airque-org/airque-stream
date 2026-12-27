#!/usr/bin/env bash
# The live environment with a made-up feed: live and live-verify, the taskmanager killed once.
# usage: tests/e2e/live_fake.sh [INT|TERM]     (from anywhere; needs Docker; takes about two minutes)
# With a signal: the live run is stopped by it halfway, instead of the taskmanager being killed.
# INT needs a foreground shell: a script started with & by a script ignores it for good.
set -euo pipefail
cd "$(dirname "$0")/../.."
signal=${1:-}
set -m   # each background command gets a process group, so INT can be sent to it as Ctrl-C would
export AIRQUE_LIVE_PROJECT=${AIRQUE_LIVE_PROJECT:-airque-live-fake}
export AIRQUE_LIVE_KAFKA_PORT=${AIRQUE_LIVE_KAFKA_PORT:-29097} AIRQUE_LIVE_UI_PORT=${AIRQUE_LIVE_UI_PORT:-8087}
export AIRQUE_LIVE_CONFIG_FILE=eddf-live-adsbfi.yaml
export AIRQUE_PSEUDONYM_KEY=$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')
out=$PWD/out-live/fake-$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p "$out"
dc() { docker compose -p "$AIRQUE_LIVE_PROJECT" -f deploy/docker-compose.live.yml --profile tools "$@"; }
trap 'deploy/live.sh down >/dev/null 2>&1' EXIT

deploy/live.sh up
deploy/live.sh verify 5 > "$out/verify.txt" &
verify=$!
for _ in $(seq 60); do grep -q '^ready$' "$out/verify.txt" && break; sleep 1; done
deploy/live.sh fake > "$out/live.txt" &
live=$!
sleep 30
case $signal in
  INT) kill -INT -- "-$live" ;;   # the whole group of live.sh, as a terminal does
  TERM) kill -TERM "$live" ;;
  *)
    taskmanager=$(dc ps -q taskmanager)
    docker kill "$taskmanager" >/dev/null
    docker start "$taskmanager" >/dev/null
    echo "killed the taskmanager once" ;;
esac
[ -z "$signal" ] || echo "sent SIG$signal after 30 s"
sent=$SECONDS
status=0
wait "$live" || status=$?
# The run lasts a minute: a signal that did nothing leaves it going for another half.
if [ -n "$signal" ] && [ $((SECONDS - sent)) -ge 15 ]; then
  echo "FAIL: live went on for $((SECONDS - sent)) s after SIG$signal"
  status=1
fi
echo "== live (exit $status)"; cat "$out/live.txt"
checked=0
wait "$verify" || checked=$?
echo "== live-verify (exit $checked)"; cat "$out/verify.txt"
job=$(dc exec -T jobmanager flink list -m jobmanager:8081 2>/dev/null | awk '/airque-stream-etl/ {print $4}')
restored=$(dc exec -T jobmanager curl -s "localhost:8081/jobs/$job/checkpoints" |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["counts"]["restored"])')
echo "checkpoints restored: $restored"
deploy/live.sh usage
[ "$status" = 0 ] && [ "$checked" = 0 ] && { [ -n "$signal" ] || [ "$restored" -ge 1 ]; } &&
  echo "LIVE FAKE PASS ${signal:+(SIG$signal)}"
