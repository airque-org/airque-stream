# airque-stream

**Two lines to see real flights, live.** In [Google Colab](https://colab.new) or Jupyter:

```python
!pip install -q "airque-stream[notebook] @ git+https://github.com/airque-org/airque-stream"
import airque_stream as aq; aq.watch("EDDF")
```

A map of the airline aircraft around Frankfurt right now, redrawn for five minutes. No account, no
key, no configuration. Real ADS-B data from [adsb.lol](https://adsb.lol) (ODbL 1.0).

Behind it: clean, privacy-filtered tracks from open ADS-B data, in a single Python process or with
Kafka and Flink.

[Live data in one call](#live-data-in-one-call) · [Without Docker](#try-it-without-docker) ·
[Pipeline](#the-pipeline) · [Licences](#licences-and-data-boundary)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/eddf-hour-dark.png">
  <img src="docs/eddf-hour-light.png" width="100%" alt="One hour of airline flights within 30 km of Frankfurt Airport: a round dial of flight tracks shaded by height, where the low ones run along a few shared paths, with an enlarged view of movements on the ground and a count of positions per height.">
</picture>

*One real hour, Frankfurt (EDDF), 2025-11-15 12:00–13:00 UTC, kept airline flights only. Lines are
smoothed for display; the numbers come from the raw points. Data: adsb.lol contributors, ODbL 1.0.*

An early release (v0.4.0) by one person. There is no evidence of stable long-term operation.

## Live data in one call

The live aircraft around an airport, without a configuration or a key. Install once:

```bash
pip install "airque-stream[notebook] @ git+https://github.com/airque-org/airque-stream"
```

(`[live]` instead of `[notebook]` is enough for everything but `watch`.)

| you want | call | you get | runs for |
|---|---|---|---|
| a map | `aq.watch("EDDF")` | map and list in a notebook | 5 minutes |
| to read it | `aq.show("EDDF")` | a printed table after each request | 2 minutes |
| values in a variable | `planes = aq.snapshot("EDDF")` | a list, one item per aircraft | about 25 s |
| a file | `aq.save("eddf.csv")` | `.csv` or `.jsonl` | 5 minutes |
| to feed your application | `aq.forward(url_or_function)` | JSON messages | until you stop it |
| to write the loop yourself | `aq.stream("EDDF")` | one state at a time | until you stop it |

All of them use adsb.lol data by default (ODbL 1.0, see below), leave out callsigns and
registrations, and keep only airline aircraft.

### watch: a map in a notebook

```python
aq.watch("EDDF")                    # five minutes; minutes=None runs until you stop the cell
```

A map and a list of the aircraft, redrawn every few seconds, in Colab or Jupyter. EDDF and EDDM are
built in, with a sketch map of runways, rivers, motorways and towns. For another airport give its
position, `aq.watch("EGLL", lat=51.4706, lon=-0.4619, timezone="Europe/London")`; it is drawn without
a map unless you make one with `python scripts/make_basemap.py EGLL` in a clone. `trail_seconds` sets
how much of each track stays (default 120, 0 for none). Keep the credit on the picture when you
share it. Notebooks can save cell output; with adsb.fi data switch that off (Colab: Edit > Notebook
settings > omit code cell output).

### snapshot: values in a variable

```python
import airque_stream as aq

planes = aq.snapshot("EDDF")
for p in planes:
    print(p.type, p.speed_kmh, p.height_m)

import pandas as pd                      # not installed by this package
pd.DataFrame(planes)
```

Fields of an item: `id`, `type`, `aircraft_class`, `surface`, `lat`, `lon`, `height_m`,
`height_reference` (`"GPS"` or `"baro"`: they differ), `speed_kmh`, `heading`, `climb_ms`, `time`.
A value the source did not give is `None`; on the ground there is no height.

### show: a readable table

```python
aq.show("EDDF")
aq.show("EDDF", fields=["type", "height", "speed"])
```

Columns: `id`, `type`, `class`, `height`, `speed`, `heading`, `climb`. The number in `#` stays with
its aircraft from table to table.

### save: a file

```python
aq.save("eddf.csv", minutes=60)          # or eddf.jsonl; running again appends
```

The licence notice is written to `eddf.csv.LICENSE.txt`: keep it with the data.

### forward: your application

```python
aq.forward("http://localhost:8000/positions", headers={"Authorization": "Bearer ..."})
aq.forward(my_function)
```

A message is `{"source", "license", "license_url", "attribution", "states": [...]}`, at most 100 states. One that
fails is reported and dropped, not sent again. `save` and `forward` refuse adsb.fi.

### stream: your own loop

```python
for s in aq.stream("EDDF"):
    print(s.model_dump(mode="json"))     # every field, raw units (m, m/s)

for kind, lat, lon in aq.stream("EDDF", fields=["type_code", "lat_deg", "lon_deg"]):
    print(kind, lat, lon)                # only these, into your variables
```

A state arrives when it is final, so after the next request.

### Options, licence and limits

| option | default | meaning |
|---|---|---|
| `source` | `"adsb.lol"` | `"adsb.lol"` or `"adsb.fi"` |
| `every` | 10 s / 5 s | seconds between requests (at least 10 / 2) |
| `radius_km` | 30 | how far around the airport, at most 460 |
| `minutes` | see above | for `watch`, `show`, `save`, `forward`, `stream`; `None` runs until you stop |
| `lat`, `lon`, `timezone` | | all three, for an airport other than EDDF and EDDM |

- **adsb.lol** ([site](https://adsb.lol/)) is ODbL 1.0: you may store and pass on the data; give the
  credit and keep a database you share under the same licence. Without `ADSBLOL_API_KEY` one address
  gets 500 requests a day, about 80 minutes at 10 s. Shared addresses, as in Colab, may hit this
  sooner. **Commercial use of the adsb.lol API needs their
  [sponsorship](https://www.adsb.lol/sponsor)**; the data licence does not replace that.
- **adsb.fi** ([site](https://adsb.fi/)) is for personal, non-commercial use only: do not store or
  redistribute it.
- Read the source's current terms before you build on it.
- Aircraft IDs differ between calls. Set `AIRQUE_PSEUDONYM_KEY` (32 characters or more, keep it
  secret) to keep them; they still change every day.

## Try it without Docker

No key, and no network after the install. Python 3.10 or newer:

```bash
git clone https://github.com/airque-org/airque-stream && cd airque-stream
python3 -m venv .venv && . .venv/bin/activate && pip install .
airque-stream demo
```

On Windows, in PowerShell:

```powershell
git clone https://github.com/airque-org/airque-stream; cd airque-stream
python -m venv .venv
.\.venv\Scripts\python -m pip install .
.\.venv\Scripts\airque-stream demo
```

Both print:

```text
179 input records = 155 states + 6 dead letters + 18 audit drops

dead letter (unreadable or late)    audit (dropped on purpose)
  late                  2             duplicate             5
  invalid_json          1             non_icao_address      1
  missing_field         1             military              1
  invalid_value         1             interesting           1
  out_of_range          1             pia                   1
                                      ladd                  1
                                      vehicle               1
                                      helicopter            1
                                      unknown_type          1
                                      non_airline_type      1
                                      no_airline_callsign   1
                                      tisb                  1
                                      outside_ground_fence  1
                                      outside_air_fence     1

PASS: every input record is accounted for, with the expected counts
```

One of the output records, as the demo prints it (`run_id` and `received_ms` change on every run):

```json
{"schema_version":1, "run_id":"run-20261227T221228Z-68ba042f3e46", "event_id":"s00000001",
"airport":"EDDF", "aircraft_id":"EDDF-20251115-A065832769989", "aircraft_class":"narrowbody",
"type_code":"A320", "segment_id":"EDDF-20251115-A065832769989-S1763208000000",
"t_ms":1763208000000, "lon_deg":8.76, "lat_deg":50.0276, "surface":"air",
"height_source_m":914.4, "height_source_reference":"pressure", "height_normal_m":null,
"height_method":null, "heading_deg_true":249.0, "ground_speed_mps":77.167, "phase":"unknown",
"provenance":"simulated", "method_id":"ordered-segments-v2", "vertical_rate_mps":-3.556,
"source":"synthetic", "received_ms":1798409548032, "quality_flags":[]}
```

## The pipeline

```mermaid
flowchart LR
    source["adsb.lol history, the synthetic sample<br/>or a live feed"] --> raw["Kafka<br/>adsb.raw.v1"]
    raw --> rules["Flink: the rules,<br/>per-key event-time ordering"]
    rules --> state["adsb.state.v1"]
    rules --> dlq["adsb.dlq.v1"]
    rules --> audit["adsb.audit.v1"]
    state --> accounts["accounting:<br/>raw = state + dlq + audit"]
    dlq --> accounts
    audit --> accounts
```

## One real hour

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

The 15,672 kept points form 884 segments (285 of a single point): 684 start after a silence, 67 at
lift-off or touch-down, none at a position jump. No record was late or repeated.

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

Kafka and Flink are not needed for one airport: the [one-call functions](#live-data-in-one-call),
`stream_local` and `run_local` apply the same rules in one Python process.

## Quick start (Docker, synthetic sample)

```bash
. deploy/out_dir.sh out   # Linux and macOS: the containers must be able to write out/
docker compose -f deploy/docker-compose.yml --profile demo run --rm --build demo
```

This starts Kafka 4.3.2 and Flink 2.3.1, submits the job, replays 179 invented records with known
faults, writes Parquet to `out/` and prints the accounting table. It ends with `PASS` or a non-zero
exit code. Ports are bound to `127.0.0.1` only. Stop with
`docker compose -f deploy/docker-compose.yml down`.

The first run builds two images. `build --no-cache` took about 2 minutes on a 16 vCPU / 64 GB VM
(GCP n2-standard-16) that already had the base images; downloading those (about 1 GB compressed)
comes on top. A whole run on a GitHub runner took about 4 to 6 minutes.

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
. deploy/out_dir.sh out
docker compose -f deploy/docker-compose.yml --profile demo run --rm --build demo \
  demo.sh /app/data/eddf.jsonl.gz
```

To draw the kept tracks of that run: `pip install -e ".[plot,parquet]"`, then
`python scripts/plot_tracks.py --parquet out/state/<file>.parquet --out data/tracks.png`. Only
states are drawn and no aircraft is labelled; an image of real data carries the source's attribution.

`data/` and `out/` are ignored by git. The slice and the raw and dead letter topics carry real
identities: keep them local. A trace that cannot be read is skipped; `slice` counts it in
`bad_traces` and warns.

## Without Docker or Kafka

For live data use the [one-call functions](#live-data-in-one-call). With your own configuration file
(from a clone):

```bash
pip install -e ".[live]"   # pydantic, PyYAML, tzdata, httpx
```

```python
from airque_stream import load_config, stream_local

cfg = load_config("configs/eddf-synthetic.yaml")   # invented records, no key needed
for state in stream_local(cfg):                    # StateV1, as soon as it is final
    print(state.aircraft_id, state.segment_id, state.lon_deg, state.lat_deg, state.t_ms)
```

The same loop reads a live source: load `configs/eddf-live-adsbfi.yaml`, set your own
`AIRQUE_PSEUDONYM_KEY` (the source's terms below apply) and give `max_seconds`, or `break` when you
have enough. For `kind: replay`, set `source.path` to the file; it is read as fast as it can be and
`source.speed` is ignored.

- `on_drop` receives every dead letter and audit record: input records = states + dropped.
- `on_status` receives the heartbeats of a live source. It is a generator, so it only works while
  you take states: a slow or stopped caller delays the requests and it cannot report `stale` then.
- A state appears when a later point, or the end, pushes it out. At `max_seconds` everything still
  held is yielded. After `break`, held points are lost and no further request is made.
- It writes no files and needs neither Kafka nor its Python package.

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

The stable names are `watch`, `show`, `snapshot`, `save`, `forward`, `stream` ([above](#live-data-in-one-call)),
`load_config`, `run_local`, `stream_local`, `StateV1`, `exclusion_reason` and `StateConsumer`. For non-Python consumers, `schemas/state.v1.schema.json` describes the output and
`schemas/source_status.v1.schema.json` the status topic.

## How it works

Rules, in order: validate, privacy, geofence (ground 5 km, air 30 km); then per run and aircraft:
drop repeats, reject late points, sort by time, cut segments; then convert to metres and metres per
second. They are plain functions in `airque_stream.rules`; the Flink job only connects them to Kafka
and keyed state.

**Order and late points.** Ordering is per key, in event time. Each aircraft has its own watermark: its newest time minus
`max_disorder_ms` (10 s). Flink's built-in watermarks are not used. A point older than the watermark
goes to the dead letter topic as `late`. Because only the aircraft's own order counts, `run_local`
and the Flink job give the same records, whatever the number of partitions.

**Segments.** A new `segment_id` starts when the local day, or ground/air, changes, after a silence
longer than `max_gap_ms`, or at a step longer than `max_step` allows. A `segment_id` is
`<aircraft_id>-S<t_ms of its first point>`, for example `EDDF-20251115-A000000000001-S1763208000000`.
The first point of the segment says why in `quality_flags`: `segment_day`, `segment_surface`, `segment_gap`, `position_jump`.
Join two points with a line only if they share a `segment_id`.

**Control messages.** Points stay buffered until a newer one pushes them out. A replay therefore ends
with one `{"control": "end", "run_id": ..., "icao24": ...}` per aircraft on the raw topic; `flush`
does the same but keeps the aircraft's state. `run_local` flushes when its input ends.

**Source outages.** `run_local` (`Result.source_status`) and the run manifest list gaps in the data
longer than `source.stale_after_ms` (30 s), over all aircraft together.

A position flagged "stale" by readsb is kept and marked `after_signal_gap`: it is the first
observation after a gap, and dropping it would remove much of the ground track.

## Known limits

- `position_jump` is proven by the synthetic sample only: the real hour has none.
- The one-call functions have only had short runs. `forward` does not send a failed message again.
- **Do not cancel the job before `verify` passes.** Kafka offsets are committed, so cancelling and
  submitting again loses the points still buffered.
- An aircraft that never gets `end` or `flush` keeps its last points until its state expires (1 day),
  and they are never written.
- Recovery is tested for a killed TaskManager only, not a JobManager crash, a Kafka crash or a
  power loss.
- State expires after 1 day (15 minutes in the live environment). In a replay where one aircraft is
  silent for more than 24 h while the job waits, its buffered points are lost and `verify` reports
  them as missing.
- Raw and state have 3 partitions, parallelism 2. No SSE bridge.
- The job state of earlier versions cannot be reused: run `down` before upgrading.
- `phase` is always `unknown`; `height_normal_m` is always null. Heights are source heights.
- Not yet a complete input for a replay viewer: no flight phases, converted heights, movement ids,
  hourly chunks or manifest. The synthetic sample says `provenance: simulated`.
- One replay at a time: dead letters without a readable `run_id` are attributed by topic offset.
- `verify` and `sink` accept only runs whose replay finished. Manifests written by an older version
  have no status: replay again.
- The job is submitted only when none of that name exists. One that is restarting or failing makes
  `submit` exit with an error; wait for it, or cancel it, then run again.
- After editing a config file, run `down` before the next run; a running job keeps the old values.
- The app image runs as a normal user (10001). `deploy/out_dir.sh` makes compose run it as you, or,
  if you are root, hands the output directory to it. Files left in `out/` by an older version belong
  to root: change their owner once. Docker Desktop on Windows needs neither.
- CI runs unit and contract tests, runs ruff, byte-compiles the sources, scans for paths and checks the compose
  files and shell scripts. The full Docker run (`e2e.yml`) is scheduled weekly and can be started by
  hand.
- Filtering and pseudonyms lower the privacy risk; they are not a statement of legal compliance.

## Recovery and the live environment

The job checkpoints every 5 s and restarts after a failure; `tests/e2e/recovery.sh replay|live`
kills the TaskManager twice during a replay and compares the result with an undisturbed run.
Delivery is at least once: deduplicate by `(run_id, event_id)`. `replay --load` sends a larger
synthetic sample and `--rate N` limits messages per second.

`deploy/docker-compose.live.yml` keeps Kafka data and checkpoints in memory and switches container
logs and core dumps off, for feeds that must not be stored.

- Kafka deletes its data within about 12 minutes. Flink memory and checkpoints hold the latest
  points of each aircraft and drop them on that aircraft's `end`. If a producer exits abnormally,
  run `down`: without new data Flink does not promise to clear expired state (15 minutes) on time.
- Use a host without swap, and never suspend or snapshot the VM.
- Whoever consumes the output of a feed such as adsb.fi must not store or redistribute it.
- `deploy/check_live_env.sh preflight|canary` checks the running environment. `canary` takes about
  15 minutes because it waits for the data to expire.

The `status` topic carries heartbeats. `StateConsumer(on_status=...)` reports a source that stops
sending them; a new `run_id` means the screen should be cleared. `on_status` needs `airport`. The clocks of
producer and consumer must agree: more than `stale_after_s` apart, it reports `stale` all the time.
`airque-stream live` sends them.

## Live sources

**What has been run on real data:** on 2026-12-27, adsb.fi once for 30 minutes (5 s interval) and
adsb.lol once with three requests (180 s interval), both around EDDF; `live-verify` passed both and
the data was gone from Kafka about 10 minutes after each run ended. The same day `stream_local`,
without Kafka, read adsb.fi once for 5 minutes: 60 requests, all answered 200, 411 records = 340
states + 71 dropped, none of them late. These are single short runs, not evidence of stable
long-term operation. On 2026-12-28 the one-call functions read adsb.lol around EDDF in runs of about
a minute or less. Everything else is tested with hand-written responses and a
made-up feed (`tests/e2e/live_fake.sh`).

```bash
export AIRQUE_PSEUDONYM_KEY="$(openssl rand -hex 32)"    # your own key; keep this shell
deploy/live.sh up                # Kafka, Flink, the job, preflight
deploy/live.sh verify 35 &       # wait until it prints "ready"
deploy/live.sh run 30            # without a number it runs until Ctrl-C
deploy/live.sh down
```

For adsb.lol, `export AIRQUE_LIVE_CONFIG_FILE=eddf-live-adsblol.yaml` before `up`. `live.sh` passes
`ADSBLOL_API_KEY` to `live` if you have one; it is not needed.

The data is gone within minutes, so `live-verify` reconciles while the run is going: every raw
record must have exactly the output the same rules give, within 60 s. It ends with `PASS` only after
`live` has ended and everything balances. It finds lost, repeated and misrouted records, not a wrong
rule. `late` means a point arrived after a newer one of the same aircraft had already been let out
or was more than 2 s ahead; it goes to the dead letter topic and is not drawn.

| source | data terms | default interval |
|---|---|---|
| [adsb.fi](https://adsb.fi/) open data | personal, non-commercial use only; name adsb.fi and link to it | 5 s |
| [adsb.lol](https://adsb.lol/) | ODbL 1.0; without `ADSBLOL_API_KEY`, 500 requests a day per address | 180 s |

The intervals are those of the Kafka `live` command and `stream_local`; the one-call functions ask
adsb.lol every 10 s. Commercial use of the adsb.lol API needs their
[sponsorship](https://www.adsb.lol/sponsor). Their terms can change: read them before you run this.
adsb.fi says nothing about storing its data.
`live` refuses to start without your key or with topics that keep data too long. It stops on HTTP
400, 401, 403, 404 or a redirect, and backs off on 429, 5xx and network errors.

- A response whose clock is more than 30 s off this machine's is ignored as a whole.
- An aircraft has no callsign until the source has sent one; until then it is dropped.
- When an aircraft is first marked as military (or otherwise private) later, what was already sent
  cannot be taken back.
- A restart is a new `run_id`, and every aircraft begins a new segment. After an abnormal exit the
  last point of each aircraft, still buffered, is never written.
- Only a killed TaskManager recovers. After a restart of Kafka, the JobManager or the machine,
  everything in memory is gone: `down`, `up`, start `live` again. One `live` at a time.
- After more than 10 minutes without the job, records are deleted before they are read, silently.
- At an interval of 180 s every adsb.lol point is a segment of its own.

**When a rule raises an error**, the job fails instead of skipping records: it restarts 10 times and
then stays `FAILED`. `live` does not notice, `live-verify` fails with a missing output. Stop `live`,
read the exception in the Flink UI (<http://127.0.0.1:8082>; it may quote data, so do not copy it
anywhere), then `deploy/live.sh down`, fix the rule, `up` and start again. Everything still in memory
is lost: records not yet processed and the buffered points.

## Licences and data boundary

- **Attribution travels with the data.** Parquet files carry `airque.source`, `airque.license` and
  `airque.attribution` in their schema metadata. `StateV1` has no licence field: whoever consumes
  the Kafka topic must meet the attribution duties of each record's `source` (`ATTRIBUTION.md`).
- **Code:** MIT.
- **adsb.lol data and anything derived from it:** ODbL 1.0, attribution and share-alike
  (`LICENSE-DATA`, `ATTRIBUTION.md`). No adsb.lol data files are in this repository; the two pictures
  in `docs/` are drawn from its data.
- **Maps** in `src/airque_stream/basemaps/`: © OpenStreetMap contributors, ODbL 1.0.
- **Other sources:** none are included. Some live feeds, adsb.fi among them, allow personal,
  non-commercial use only. The MIT licence on this code gives no right to any feed's data; check
  the provider's terms before you connect one.

## Development

```bash
pip install -e ".[dev,kafka,parquet]"
pytest
ruff check .
python scripts/export_schema.py   # after changing StateV1 or SourceStatusV1
python scripts/scan_paths.py      # no machine paths, bucket names or data files
```
