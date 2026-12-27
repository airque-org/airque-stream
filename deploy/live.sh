#!/usr/bin/env bash
# The live environment. Keep one shell for all commands: the job and the tools need the same key.
# usage: deploy/live.sh up | run [minutes] | verify [minutes] | usage | down
# $AIRQUE_PSEUDONYM_KEY (yours, at least 32 bytes), $AIRQUE_LIVE_CONFIG_FILE, $AIRQUE_LIVE_PROJECT.
set -euo pipefail
cd "$(dirname "$0")/.."
export AIRQUE_LIVE_CONFIG_FILE=${AIRQUE_LIVE_CONFIG_FILE:-eddf-live-adsbfi.yaml}
project=${AIRQUE_LIVE_PROJECT:-airque-live}
[ "${1:-}" = down ] || . deploy/out_dir.sh "${AIRQUE_LIVE_OUT_DIR:-out-live}"
compose=(docker compose -p "$project" -f deploy/docker-compose.live.yml --profile tools)
dc() { "${compose[@]}" "$@"; }
need_key() {
  local key=${AIRQUE_PSEUDONYM_KEY:-}
  [ "${#key}" -ge 32 ] || { echo "set AIRQUE_PSEUDONYM_KEY (at least 32 bytes)" >&2; exit 2; }
}
# Run one program in a tools container and return its exit code; Ctrl-C and SIGTERM stop it cleanly.
# Compose itself must not get the signal: it quits at once (exit 130), cuts the output and may leave
# the program running. So it gets a process group of its own, and the signal goes to the container.
attached() {   # container name, then the arguments of `compose run`
  local name=$1 child signalled status
  shift
  set -m
  "${compose[@]}" run --rm --no-deps -T --name "$name" "$@" < /dev/null &
  child=$!
  trap 'signalled=1; docker kill --signal INT "$name" >/dev/null || true' INT TERM
  while :; do
    signalled=0 status=0
    wait "$child" || status=$?
    [ "$signalled" = 1 ] || return "$status"
  done
}
case ${1:-} in
  up)
    need_key
    dc build
    dc up -d kafka jobmanager taskmanager
    dc run --rm -T submit
    deploy/check_live_env.sh preflight "$project" ;;
  run | verify)
    need_key
    command=live
    [ "$1" = run ] || command=live-verify
    attached "$project-$command" tools airque-stream "$command" ${2:+--minutes "$2"} ;;
  fake)   # tests/e2e/live_fake.sh: `live` with a made-up feed, started the same way
    need_key
    attached "$project-fake" -v "$PWD/tests:/app/tests:ro" tools python tests/e2e/live_fake.py ;;
  usage)   # what the data takes in memory
    ids=$(dc ps -q)   # with no id, docker stats would list every container of the host
    [ -n "$ids" ] || { echo "nothing is running in $project" >&2; exit 1; }
    dc exec -T kafka du -sh /var/lib/kafka/data
    dc exec -T jobmanager du -sh /checkpoints
    docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' $ids ;;
  down) dc down ;;   # never -v
  *) echo "usage: deploy/live.sh up | run [minutes] | verify [minutes] | usage | down" >&2; exit 2 ;;
esac
