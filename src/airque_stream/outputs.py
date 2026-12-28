"""snapshot(), show(), save() and forward(): live states returned, printed, stored or sent on.

save() and forward() take only sources whose licence allows storing and passing on, which of the
built-in ones is adsb.lol (ODbL 1.0). All take the airport options of stream().
"""
from __future__ import annotations

import csv
import sys
import time
from collections import namedtuple
from collections.abc import Callable, Sequence
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from .schemas import StateV1
from .viewer import COLUMNS, SOURCES, Board, airport_config, stream

SHARABLE = ("adsb.lol",)
LICENSE_URL = "https://opendatacommons.org/licenses/odbl/1-0/"
NOTICE = ("Aircraft data: adsb.lol contributors (https://adsb.lol), Open Database License (ODbL) 1.0\n"
          f"{LICENSE_URL}\n"
          "Processed by airque-stream. If you share this data or a database made from it, keep this notice\n"
          "and offer it under the same licence.\n")
BATCH = 100          # forward(): at most this many states in one send
TIMEOUT_S = 10


# what show() can print: name -> (heading, width); in the order of Board.row() after its number
SHOWN = {"id": ("ID", 4), "type": ("TYPE", 5), "class": ("CLASS", 12), "height": ("HEIGHT m", 11),
         "speed": ("km/h", 5), "heading": ("HEADING", 7), "climb": ("CLIMB m/s", 9)}
assert len(SHOWN) == len(COLUMNS) - 1


def show(airport: str = "EDDF", minutes: float | None = 2, *, fields: Sequence[str] | None = None,
         source: str = "adsb.lol", every: float | None = None, transport=None, clock=time.time,
         sleep=time.sleep, **options) -> None:
    """Print a readable table of the aircraft around an airport, again after each request.

    show("EDDF")                                     # two minutes, every column
    show("EDDF", fields=["type", "height", "speed"]) # your columns, in your order

    Columns: id, type, class, height (GPS or barometric, or "ground"), speed (km/h), heading, climb.
    "#" is the same aircraft from table to table; the time is the airport's. Nothing is written to
    disk. `options` are those of stream() (radius_km, lat, lon, timezone).
    """
    names = list(SHOWN) if fields is None else fields
    if isinstance(names, str) or not names or any(name not in SHOWN for name in names):
        raise ValueError(f"fields is a list of names out of: {', '.join(SHOWN)}")
    cfg = airport_config(airport, source=source, every=every, **options)
    board, zone = Board(cfg.airport, 0, source), ZoneInfo(cfg.airport.timezone)
    wait = cfg.source.poll_interval_s
    board.gone_ms = max(board.gone_ms, round(wait * 2500))
    printed, new = None, False

    def table(*_, last=False) -> None:
        nonlocal printed, new
        if not new or (not last and printed is not None and clock() - printed < wait * 0.9):
            return
        printed, new = clock(), False
        latest = board.latest()
        when = datetime.fromtimestamp(max(s.t_ms for s in latest) / 1000, zone)
        print(f"\n{cfg.airport.icao}  {when:%H:%M:%S}  {len(latest)} aircraft")
        print("  ".join([f"{'#':>3}"] + [f"{SHOWN[n][0]:>{SHOWN[n][1]}}" for n in names]))
        for state in latest:
            values = dict(zip(SHOWN, board.row(state)[1:]))
            print("  ".join([f"{board.numbers[state.aircraft_id]:>3}"]
                            + [f"{values[n]:>{SHOWN[n][1]}}" for n in names]))

    states = stream(airport, minutes, source=source, every=every, on_status=table, transport=transport,
                    clock=clock, sleep=sleep, **options)
    print("waiting for the first aircraft...", flush=True)
    try:
        for state in states:
            board.add(state)
            new = True
    except KeyboardInterrupt:
        print("stopped")
    table(last=True)
    print(f"\n{SOURCES[source]['credit']}")


Plane = namedtuple("Plane", "id type aircraft_class surface lat lon height_m height_reference speed_kmh "
                            "heading climb_ms time")


def snapshot(airport: str = "EDDF", *, source: str = "adsb.lol", every: float | None = None, transport=None,
             clock=time.time, sleep=time.sleep, **options) -> list[Plane]:
    """The aircraft around an airport right now, as a list you can keep in a variable.

    planes = snapshot("EDDF")
    for p in planes:
        print(p.type, p.speed_kmh, p.height_m)
    table = pandas.DataFrame(planes)

    It takes about 25 seconds with adsb.lol (three requests) and returns one item per aircraft, its
    newest point. Fields of an item: id (the pseudonym), type, aircraft_class, surface ("air" or
    "ground"), lat, lon, height_m with height_reference ("GPS" or "baro"), speed_kmh, heading
    (degrees), climb_ms (metres per second) and time (the airport's). A value the source did not
    give is None; on the ground there is no height. Nothing is written to disk. `options` are those
    of stream() (radius_km, lat, lon, timezone).
    """
    cfg = airport_config(airport, source=source, every=every, **options)
    zone, answered = ZoneInfo(cfg.airport.timezone), []

    def status(event) -> None:
        if event.status == "ok":
            answered.append(True)

    newest: dict[str, StateV1] = {}
    states = stream(airport, cfg.source.poll_interval_s * 2.5 / 60, source=source, every=every,
                    on_status=status, transport=transport, clock=clock, sleep=sleep, **options)
    for state in states:
        if state.aircraft_id not in newest or state.t_ms >= newest[state.aircraft_id].t_ms:
            newest[state.aircraft_id] = state
    if not newest and not answered:   # an empty list must mean an empty sky
        raise RuntimeError(f"no usable answer from {source}: try again later")

    def plane(s: StateV1) -> Plane:
        basis = {"wgs84_ellipsoid": "GPS", "pressure": "baro"}.get(s.height_source_reference)
        height = None if s.surface == "ground" else s.height_source_m
        return Plane(s.aircraft_id, s.type_code, s.aircraft_class, s.surface, s.lat_deg, s.lon_deg,
                     None if height is None else round(height), None if height is None else basis,
                     None if s.ground_speed_mps is None else round(s.ground_speed_mps * 3.6),
                     s.heading_deg_true, s.vertical_rate_mps, datetime.fromtimestamp(s.t_ms / 1000, zone))

    return [plane(s) for s in newest.values()]


def _check(source: str, options: dict) -> None:
    if "fields" in options:
        raise ValueError("fields is an option of stream() only")
    if source not in SHARABLE:
        allowed = ", ".join(SHARABLE)
        why = f": {SOURCES[source]['terms']}" if source in SOURCES else ""
        raise ValueError(f"only {allowed} data may be stored or passed on, not {source}{why}")


def save(path: str | Path, airport: str = "EDDF", minutes: float | None = 5, *,
         source: str = "adsb.lol", **options) -> int:
    """Append live states to a file until `minutes` are over or you stop it. Returns how many.

    save("eddf.csv")                          # five minutes around EDDF
    save("eddf.jsonl", minutes=60, every=30)  # one JSON object per line

    The name ends in .csv or .jsonl. The licence notice goes into `<file>.LICENSE.txt` next to it;
    keep the two together. `options` are those of stream() (every, radius_km, lat, lon, timezone).
    """
    _check(source, options)
    path = Path(path)
    kind = path.suffix.lower()
    if kind not in (".csv", ".jsonl"):
        raise ValueError("the file name must end in .csv or .jsonl")
    states = stream(airport, minutes, source=source, **options)   # fails here, before a file is made
    path.parent.mkdir(parents=True, exist_ok=True)
    Path(f"{path}.LICENSE.txt").write_text(NOTICE, encoding="utf-8")
    count = 0
    with path.open("a", encoding="utf-8", newline="") as file:
        if kind == ".csv":
            table = csv.DictWriter(file, fieldnames=list(StateV1.model_fields))
            if file.tell() == 0:
                table.writeheader()
        try:
            for state in states:
                if kind == ".csv":
                    row = state.model_dump(mode="json")
                    row["quality_flags"] = ";".join(row["quality_flags"])
                    table.writerow(row)
                else:
                    file.write(state.model_dump_json() + "\n")
                file.flush()
                count += 1
        except KeyboardInterrupt:
            print("stopped", file=sys.stderr)
    return count


def _poster(url: str, headers: dict | None) -> Callable[[dict], None]:
    import httpx

    def post(message: dict) -> None:
        # no redirects: they could take the data and the headers somewhere else
        response = httpx.post(url, json=message, headers=headers, timeout=TIMEOUT_S, follow_redirects=False)
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f"http {response.status_code}")

    return post


def forward(to: str | Callable[[dict], None], airport: str = "EDDF", minutes: float | None = None, *,
            source: str = "adsb.lol", headers: dict | None = None, transport=None, clock=time.time,
            sleep=time.sleep, **options) -> dict[str, int]:
    """Send live states to your application until `minutes` are over or you stop it.

    forward("http://localhost:8000/positions")   # HTTP POST with JSON
    forward(my_function)                         # or call your own function

    Each message is {"source", "license", "license_url", "attribution", "states": [...]} with at most 100 states,
    sent about once per request to the source. `headers` go with each POST (for a token). A message
    that fails is reported and dropped, not sent again. Returns {"sent": n, "failed": n} in states.
    """
    _check(source, options)
    if isinstance(to, str) and not to.startswith(("http://", "https://")):
        raise ValueError("give an http:// or https:// address, or a function")
    send = _poster(to, headers) if isinstance(to, str) else to
    waiting, counts = [], {"sent": 0, "failed": 0}

    def flush(*_) -> None:
        while waiting:
            batch = waiting[:BATCH]
            del waiting[:BATCH]
            try:
                send({"source": source, "license": "ODbL-1.0", "license_url": LICENSE_URL,
                      "attribution": "adsb.lol contributors (https://adsb.lol)", "states": batch})
                counts["sent"] += len(batch)
            except Exception as error:   # its message may carry the address or a token: the type only
                counts["failed"] += len(batch)
                what = str(error) if str(error).startswith("http ") else type(error).__name__
                print(f"could not send {len(batch)} states: {what}", file=sys.stderr)

    states = stream(airport, minutes, source=source, on_status=flush, transport=transport, clock=clock,
                    sleep=sleep, **options)   # the heartbeats send what is waiting
    try:
        for state in states:
            waiting.append(state.model_dump(mode="json"))
            if len(waiting) >= BATCH:
                flush()
    except KeyboardInterrupt:
        print("stopped", file=sys.stderr)
    flush()
    return counts
