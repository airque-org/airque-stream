"""Invented traffic with a known number of good, broken, late, repeated and private records.

All identities are made up (TST callsigns, ZZ registrations, low unallocated addresses).
"""
from __future__ import annotations

import json
import random
from typing import Iterator

T0 = 1_763_208_000_000   # 2025-11-15T12:00:00Z
EXPECTED_RAW = 179
EXPECTED_STATES = 155
EXPECTED_REASONS = {
    "late": 2, "invalid_json": 1, "missing_field": 1, "invalid_value": 1, "out_of_range": 1,
    "non_icao_address": 1, "military": 1, "interesting": 1, "pia": 1, "ladd": 1, "vehicle": 1,
    "helicopter": 1, "unknown_type": 1, "non_airline_type": 1, "no_airline_callsign": 1, "tisb": 1,
    "outside_ground_fence": 1, "outside_air_fence": 1, "duplicate": 5,
}
EXPECTED_CONTROLS = 22
EXPECTED_SHAPE = {"segments": 11, "stale": 1,
                  "flags": {"position_jump": 2, "segment_gap": 2, "segment_surface": 1}}


EXPECTED_LOAD = {"states": 29330, "reasons": {"late": 200},
                 "shape": {"segments": 347, "stale": 0, "flags": {"position_jump": 80, "segment_gap": 67}}}


def load(aircraft: int = 200, points: int = 150, flushes: int = 0) -> Iterator[str]:
    """A bigger sample for the recovery test: 29,530 records with disorder, gaps, jumps and late points.

    flushes > 0 adds that many "flush" controls in the middle of every aircraft's records.
    """
    rnd, rows = random.Random(7), []
    for a in range(aircraft):
        icao = f"{0x010000 + a:06x}"

        def record(t, lon, icao=icao):
            return {"schema_version": 1, "source": "synthetic", "license": "synthetic", "icao24": icao, "t_ms": t,
                    "meta": {"type_code": "A320", "db_flags": 0, "category": "A3", "callsigns": ["TST101"],
                             "registration": "ZZ-TEST"},
                    "point": {"lat": 50.03, "lon": round(lon, 6), "ground": False, "alt_baro_ft": 3000.0, "flags": 0,
                              "position_source": "adsb_icao"}}

        for i in range(points):
            if a % 3 == 0 and 60 <= i < 70:
                continue
            t = T0 + i * 4000 + a
            rows.append((t + rnd.randint(0, 5000),
                         record(t, 8.5 + (i + 1) * 0.002 + (0.1 if a % 5 == 0 and i == 100 else 0))))
        rows.append((T0 + 300_000, record(T0 + 120_001 + a, 8.5)))   # one point far too late
    rows.sort(key=lambda row: row[0])
    sent, at = {}, {points * j // (flushes + 1) for j in range(1, flushes + 1)}
    for n, (_, record) in enumerate(rows, 1):
        yield json.dumps({"event_id": f"s{n:08d}", **record})
        icao = record["icao24"]
        sent[icao] = sent.get(icao, 0) + 1
        if sent[icao] in at:
            yield json.dumps({"schema_version": 1, "control": "flush", "icao24": icao})


def _record(n, icao24, t_ms, point, **meta):
    return {
        "schema_version": 1, "event_id": f"s{n:08d}", "source": "synthetic", "license": "synthetic",
        "icao24": icao24, "t_ms": t_ms,
        "meta": {"type_code": "A320", "db_flags": 0, "category": "A3", "callsigns": ["TST101"],
                 "registration": "ZZ-TEST", **meta},
        "point": point,
    }


def _ground(i=0, lat=50.0333):
    return {"lat": lat, "lon": round(8.5600 + i * 0.0005, 6), "ground": True, "gs_kt": 12.0,
            "track_deg": 69.0, "flags": 0, "position_source": "adsb_icao"}


def _air(i=0, lat=50.0276):
    return {"lat": lat, "lon": round(8.7600 - i * 0.004, 6), "ground": False,
            "alt_baro_ft": 3000.0 - i * 50, "geom_alt_ft": 3300.0 - i * 50 if i % 2 else None,
            "gs_kt": 150.0, "track_deg": 249.0, "vert_rate_fpm": -700.0, "flags": 0,
            "position_source": "adsb_icao"}


def records() -> Iterator[str]:
    """JSON lines in arrival order, without run_id and received_ms; replay adds both."""
    n = 0

    def make(icao24, t_ms, point, **meta):
        nonlocal n
        n += 1
        return _record(n, icao24, t_ms, point, **meta)

    def level(i, **changes):
        return {**_air(0), "alt_baro_ft": 2000.0, "geom_alt_ft": None, "lon": round(8.7600 - i * 0.004, 6), **changes}

    sends = []   # (arrival time in ms, order of creation, record)

    def add(at, record):
        sends.append((at, len(sends), record))

    wide = {"type_code": "A359", "callsigns": ["TST202"], "registration": "ZZ-WIDE"}
    for i in range(40):
        t = T0 + i * 2000
        delay = 5000 if i in (10, 20, 30) else 0   # arrives 5 s late: sorted back in, kept
        add(t + delay, make("00aa01", t, _air(i)))
        add(t, make("00aa02", t, _air(i, lat=50.0400), **wide))
        add(t, make("00aa03", t, _ground(i), type_code="E190", callsigns=["TST303"], registration="ZZ-RJET"))
        if i in (0, 7, 14, 21, 28):   # the same position again, as a new event
            add(t + 1, make("00aa02", t, _air(i, lat=50.0400), **wide))
    for i in (*range(5), *range(19, 24)):   # silent for 30 s: a new segment
        add(T0 + i * 2000, make("00aa07", T0 + i * 2000, level(i, lat=50.0500)))
    for i in range(10):                     # one position jumps away and back
        add(T0 + i * 2000, make("00aa08", T0 + i * 2000,
                                level(i, lat=50.0600, **({"lon": 8.5400} if i == 5 else {}))))
    for i in range(10):                     # lift-off
        add(T0 + i * 2000, make("00aa09", T0 + i * 2000, _ground(i) if i < 5 else
                                level(0, lat=50.0333, lon=round(8.5600 + i * 0.0005, 6))))
    for i in range(70, 75):                 # after a 60 s outage of the whole source
        add(T0 + i * 2000, make("00aa01", T0 + i * 2000, level(i, lat=50.0276)))
    for k in (1, 2):                        # more than 60 s old: too late
        add(T0 + 150_000, make("00aa01", T0 + k, level(0)))
    lines = [json.dumps(record) for _, _, record in sorted(sends, key=lambda x: x[:2])]
    private = [
        ("~00bb01", {}), ("00bb02", {"db_flags": 1}), ("00bb03", {"db_flags": 2}),
        ("00bb04", {"db_flags": 4}), ("00bb05", {"db_flags": 8}),
        ("00bb06", {"category": "C2", "type_code": "GND"}),
        ("00bb07", {"category": "A7", "type_code": "EC35"}), ("00bb08", {"type_code": None}),
        ("00bb09", {"type_code": "C172"}), ("00bb0a", {"callsigns": ["ZZPRIV"]}),
    ]
    lines += [json.dumps(make(icao, T0, _ground(), **meta)) for icao, meta in private]
    lines.append(json.dumps(make("00aa04", T0, {**_ground(), "position_source": "tisb_icao"})))
    lines.append(json.dumps(make("00aa05", T0, _ground(lat=50.1000))))
    lines.append(json.dumps(make("00aa06", T0, _air(lat=50.4000))))
    lines.append('{"schema_version": 1, "event_id": "broken"')                    # invalid_json
    missing = make("00cc01", T0, _ground())
    del missing["t_ms"]
    lines.append(json.dumps(missing))
    lines.append(json.dumps(make("00cc02", T0, {**_ground(), "gs_kt": "fast"})))  # invalid_value
    lines.append(json.dumps(make("00cc03", T0, _ground(lat=95.0))))               # out_of_range
    yield from lines
