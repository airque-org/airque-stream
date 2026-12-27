# airque-stream

Turns raw aircraft positions into clean, privacy-filtered airport tracks, with Kafka and Flink
or in a single Python process.

One hour around Frankfurt Airport (EDDF), 2025-11-15 12:00–13:00 UTC, replayed from adsb.lol
history through Kafka and Flink:

| | records | share |
|---|---:|---:|
| raw (received) | 25,051 | 100 % |
| **kept (state)** | **15,672** | **62.6 %** |
| dropped: not an airline aircraft type | 5,329 | 21.3 % |
| dropped: airborne outside 30 km | 2,112 | 8.4 % |
| dropped: unknown type | 714 | 2.9 % |
| dropped: helicopter | 473 | 1.9 % |
| dropped: ground vehicle | 441 | 1.8 % |
| dropped: LADD (owner asked for limited display) | 289 | 1.2 % |
| dropped: military | 14 | 0.1 % |
| dead letter: airborne without any altitude | 7 | 0.0 % |

`raw = state + dlq + audit`: 25,051 = 15,672 + 7 + 9,372. The Flink output equals the in-process
result record by record, two runs give the same result, and no address, registration or callsign
of the 203 input aircraft appears in the state topic or the Parquet file. Kept: 133 aircraft.
Measured on a 32 vCPU / 125 GB VM: cutting the slice from the 3 GB day took 21 s, replay until all
records were accounted for took 16–19 s with the job already running.

## What you get over calling a live API

- **Bad data is stopped with a reason.** Every input record ends in exactly one of state, dead
  letter or audit.
- **Airline flights only, by default.** Military, private, business, helicopter and vehicle
  traffic is dropped; the rest gets a pseudonym that changes every day.
- **Replay.** The same input gives the same output, so a problem can be reproduced.

If you only want a few aircraft on a map, call an API directly. Kafka and Flink are not needed for
one airport either: `run_local` applies the same rules in one Python process.

## Quick start (Docker, synthetic sample)

```bash
docker compose -f deploy/docker-compose.yml --profile demo run --rm --build demo
```

This starts Kafka 4.3.2 and Flink 2.3.1, submits the job, replays 142 invented records with known
faults, writes Parquet to `out/` and prints the accounting table. It ends with `PASS` or a non-zero
exit code. Ports are bound to `127.0.0.1` only. Stop with
`docker compose -f deploy/docker-compose.yml down`.

## Real data

Real input needs your own pseudonym key. The public demo key is refused for anything that is not
synthetic.

```bash
pip install -e .
# download all parts of one day from https://github.com/adsblol/globe_history_2025/releases
airque-stream slice --config configs/eddf.yaml --input "<download dir>/*.tar.*" --airport EDDF \
  --start 2025-11-15T12:00Z --minutes 60 --out data/eddf.jsonl.gz

export AIRQUE_CONFIG_FILE=eddf.yaml
export AIRQUE_PSEUDONYM_KEY="$(openssl rand -hex 32)"
docker compose -f deploy/docker-compose.yml --profile demo run --rm --build demo \
  demo.sh /app/data/eddf.jsonl.gz
```

`data/` and `out/` are ignored by git. The slice and the raw and dead letter topics carry real
identities: keep them local.

## Using the library

```bash
pip install -e .            # rules only: pydantic, PyYAML, tzdata
pip install -e ".[kafka]"   # plus StateConsumer, replay, verify
```

```python
from airque_stream import load_config, run_local
from airque_stream.adapters.replay import read_lines

cfg = load_config("configs/eddf.yaml")        # key from $AIRQUE_PSEUDONYM_KEY
# The same rules Flink runs. Slice files carry no run_id, so give one.
result = run_local(cfg, read_lines("data/eddf.jsonl.gz"), run_id="demo")
print(len(result.states), len(result.dlq), result.dropped)
```

```python
from airque_stream import StateConsumer

with StateConsumer("localhost:29092", airport="EDDF") as stream:
    for state in stream:                      # StateV1
        print(state.aircraft_id, state.lon_deg, state.lat_deg, state.t_ms)
```

The stable names are `load_config`, `run_local`, `StateV1`, `exclusion_reason` and
`StateConsumer`. `schemas/state.v1.schema.json` describes the output for non-Python consumers.

## How it works

```
adsb.lol release --slice--> file --replay--> adsb.raw.v1 --Flink--> adsb.state.v1 --> Parquet
                                                            |-----> adsb.dlq.v1
                                                            '-----> adsb.audit.v1
```

Rules, in order: validate, privacy, geofence (ground 5 km, air 30 km), dedupe (run, aircraft,
time), convert to metres and metres per second. They are plain functions in `airque_stream.rules`;
the Flink job only connects them to Kafka and keyed state.

A position flagged "stale" by readsb is kept and marked `after_signal_gap`: it is the first
observation after a gap, and dropping it would remove much of the ground track.

## Known limits

- **No gap or jump splitting yet.** `segment_id` is one per aircraft and day. Do not draw a line
  between two points just because they share it; check the time between them.
- No event-time windows or watermarks; records are processed in arrival order.
- Checkpoints are switched on, but recovery has not been tested. Delivery is at least once.
- One partition, parallelism 1. No live sources, no SSE bridge.
- `phase` is always `unknown`; `height_normal_m` is always null. Heights are source heights.
- One replay at a time: dead letters without a readable `run_id` are attributed by topic offset.
- `verify` and `sink` accept only runs whose replay finished. Manifests written by an older version
  have no status: replay again.
- The job is submitted only when none of that name exists. One that is restarting or failing makes
  `submit` exit with an error; wait for it, or cancel it, then run again.
- After editing a config file, run `down` before the next run; a running job keeps the old values.
- On Linux the files in `out/` are owned by root.
- CI runs unit and contract tests, byte-compiles the sources, scans for paths and checks the compose
  file. The full Docker run is a manual workflow (`e2e.yml`); its duration on GitHub is not measured yet.
- Filtering and pseudonyms lower the privacy risk; they are not a statement of legal compliance.

## Licences and data boundary

- **Attribution travels with the data.** Parquet files carry `airque.source`, `airque.license` and
  `airque.attribution` in their schema metadata. `StateV1` has no licence field: whoever consumes
  the Kafka topic must meet the attribution duties of each record's `source` (`ATTRIBUTION.md`).
- **Code:** MIT.
- **adsb.lol data and anything derived from it:** ODbL 1.0, attribution and share-alike
  (`LICENSE-DATA`, `ATTRIBUTION.md`). No data is included in this repository.
- **Other sources:** none are included. Some live feeds, adsb.fi among them, allow personal,
  non-commercial use only. The MIT licence on this code gives no right to any feed's data; check
  the provider's terms before you connect one.

## Development

```bash
pip install -e ".[dev,kafka,parquet]"
pytest
python scripts/export_schema.py   # after changing StateV1
python scripts/scan_paths.py      # no machine paths, bucket names or data files
```
