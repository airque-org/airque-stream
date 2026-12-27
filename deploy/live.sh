#!/usr/bin/env bash
# The live environment. Keep one shell for all commands: the job and the tools need the same key.
# usage: deploy/live.sh up | run [minutes] | verify [minutes] | usage | down
# $AIRQUE_PSEUDONYM_KEY (yours, at least 32 bytes), $AIRQUE_LIVE_CONFIG_FILE, $AIRQUE_LIVE_PROJECT.
set -euo pipefail
cd "$(dirname "$0")/.."
export AIRQUE_LIVE_CONFIG_FILE=${AIRQUE_LIVE_CONFIG_FILE:-eddf-live-adsbfi.yaml}
project=${AIRQUE_LIVE_PROJECT:-airque-live}
compose=(docker compose -p "$project" -f deploy/docker-compose.live.yml --profile tools)
dc() { "${compose[@]}" "$@"; }
need_key() {
  local key=${AIRQUE_PSEUDONYM_KEY:-}
  [ "${#key}" -ge 32 ] || { echo "set AIRQUE_PSEUDONYM_KEY (at least 32 bytes)" >&2; exit 2; }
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
    # exec: a signal sent to this script must reach compose, which passes it on to the program.
    exec "${compose[@]}" run --rm --no-deps -T tools airque-stream "$command" ${2:+--minutes "$2"} ;;
  usage)   # what the data takes in memory
    ids=$(dc ps -q)   # with no id, docker stats would list every container of the host
    [ -n "$ids" ] || { echo "nothing is running in $project" >&2; exit 1; }
    dc exec -T kafka du -sh /var/lib/kafka/data
    dc exec -T jobmanager du -sh /checkpoints
    docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' $ids ;;
  down) dc down ;;   # never -v
  *) echo "usage: deploy/live.sh up | run [minutes] | verify [minutes] | usage | down" >&2; exit 2 ;;
esac
