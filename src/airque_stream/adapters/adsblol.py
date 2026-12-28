"""Cut an airport/time slice out of an adsb.lol historical release (readsb traces, ODbL 1.0).

The release is a tar split into parts (name.tar.aa, name.tar.ab, ...) holding one gzipped JSON
trace per aircraft and day. Aircraft facts (type, flags, category, callsigns) are collected over
the whole trace and attached to every point, because single points often carry none.

Nothing is filtered for privacy here: the output carries real identities and stays local.
Points without a position are outside every slice by definition.
"""
from __future__ import annotations

import glob
import gzip
import io
import json
import tarfile
from math import asin, cos, degrees, radians, sin
from multiprocessing import Pool
from pathlib import Path
from typing import Iterator

from ..rules.geofence import reach_m

SOURCE, LICENSE = "adsb.lol", "ODbL-1.0"
# Half side of the pre-cut around the air circle centre: the fences plus a margin, never less than the
# minimum. What it leaves out is not counted anywhere, so it must hold both fences whole.
BOX_MIN_M, BOX_MARGIN_M = 40_000, 10_000
BATCH = 512


class _Parts(io.RawIOBase):
    """The split tar parts read as one stream."""

    def __init__(self, paths):
        self.paths, self.file = list(paths), None

    def readable(self):
        return True

    def readinto(self, buffer):
        while True:
            if self.file is None:
                if not self.paths:
                    return 0
                self.file = open(self.paths.pop(0), "rb")
            count = self.file.readinto(buffer)
            if count:
                return count
            self.file.close()
            self.file = None


def precut_box(airport) -> tuple[float, float, float, float]:
    """(lat, lon, half height, half width) in degrees. The geofence rule follows."""
    centre, reach = airport.air, reach_m(airport)
    half, east = max(BOX_MIN_M, reach + BOX_MARGIN_M), cos(radians(centre.lat))
    # A large circle is widest in longitude poleward of its centre: more than half / east says.
    widest = degrees(asin(min(1.0, sin(reach / 6_371_000) / east)))
    return centre.lat, centre.lon, half / 110_540, max(half / (111_320 * east), widest)


def parse_trace(data: bytes, box, start_ms: int, end_ms: int) -> list[dict]:
    """Raw records (without event_id) of one aircraft inside the box and time window."""
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    doc = json.loads(data)
    rows = doc.get("trace") or []
    base = doc.get("timestamp")
    if base is None:
        raise ValueError("trace without a timestamp")
    lat0, lon0, dlat, dlon = box

    def get(row, index):
        return row[index] if len(row) > index else None

    inside = []
    for row in rows:
        lat, lon = get(row, 1), get(row, 2)
        if lat is None or lon is None or abs(lat - lat0) > dlat or abs(lon - lon0) > dlon:
            continue
        t_ms = round((base + row[0]) * 1000)
        if start_ms <= t_ms < end_ms:
            inside.append((t_ms, row))
    if not inside:
        return []
    details = [row[8] for row in rows if isinstance(get(row, 8), dict)]
    meta = {
        "type_code": doc.get("t") or None,
        "db_flags": doc.get("dbFlags") or 0,
        "category": max((d.get("category") or "" for d in details), default="") or None,
        "callsigns": sorted({d["flight"].strip() for d in details if d.get("flight", "").strip()}),
        "registration": doc.get("r") or None,
    }
    records = []
    for t_ms, row in inside:
        altitude, lat, lon = get(row, 3), row[1], row[2]
        ground = altitude == "ground"
        records.append({
            "schema_version": 1, "source": SOURCE, "license": LICENSE, "icao24": doc["icao"], "t_ms": t_ms,
            "meta": meta,
            "point": {
                "lat": lat, "lon": lon, "ground": ground,
                "alt_baro_ft": None if ground else altitude,
                "geom_alt_ft": get(row, 10), "gs_kt": get(row, 4), "track_deg": get(row, 5),
                "vert_rate_fpm": get(row, 7), "flags": get(row, 6) or 0, "position_source": get(row, 9),
            },
        })
    return records


def _parse(job) -> list[dict] | None:
    """None for a trace that cannot be read: one bad file must not stop the whole day."""
    try:
        return parse_trace(*job)
    except Exception:   # not reported in detail: the message could quote the trace
        return None


def _members(paths) -> Iterator[bytes]:
    with tarfile.open(fileobj=io.BufferedReader(_Parts(paths), 1 << 20), mode="r|") as tar:
        for member in tar:
            name = member.name.rsplit("/", 1)[-1]
            if member.isfile() and name.startswith("trace_full_") and name.endswith(".json"):
                yield tar.extractfile(member).read()


def cut(pattern: str, airport, start_ms: int, minutes: float, out: str | Path, workers: int | None = None) -> dict:
    """Write the slice as gzipped JSON lines ordered by time. Returns counts."""
    paths = sorted(glob.glob(pattern))
    if not paths:
        raise FileNotFoundError(f"no input matches {pattern}")
    box = precut_box(airport)
    end_ms = start_ms + round(minutes * 60_000)
    records, traces, bad = [], 0, 0

    def parse(pool, batch):
        nonlocal bad
        for found in pool.map(_parse, batch):
            if found is None:
                bad += 1
            else:
                records.extend(found)

    with Pool(workers) as pool:
        batch = []
        for data in _members(paths):
            batch.append((data, box, start_ms, end_ms))
            traces += 1
            if len(batch) == BATCH:
                parse(pool, batch)
                batch = []
        parse(pool, batch)
    records.sort(key=lambda r: (r["t_ms"], r["icao24"]))
    out = Path(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(out, "wt", encoding="utf-8") as file:
        for number, record in enumerate(records, 1):
            # A running number: an identity-derived event_id could be reversed by brute force.
            file.write(json.dumps({"event_id": f"e{number:08d}", **record}, separators=(",", ":")) + "\n")
    return {"traces": traces, "aircraft": len({r["icao24"] for r in records}), "records": len(records),
            "bad_traces": bad}
