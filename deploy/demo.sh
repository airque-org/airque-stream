#!/bin/sh
# Replay (synthetic sample, or the slice given as $1), write Parquet, check the accounts.
set -eu
if [ "$#" -gt 0 ]; then airque-stream replay --path "$1"; else airque-stream replay; fi
airque-stream sink
airque-stream verify
