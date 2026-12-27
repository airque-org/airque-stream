"""Invented traffic with a known number of good, broken, repeated and private records.

All identities are made up (TST callsigns, ZZ registrations, low unallocated addresses).
"""
from __future__ import annotations

import json
from typing import Iterator

T0 = 1_763_208_000_000   # 2025-11-15T12:00:00Z
POINTS = 40
EXPECTED_RAW = 142
EXPECTED_STATES = 120
EXPECTED_REASONS = {
    "invalid_json": 1, "missing_field": 1, "invalid_value": 1, "out_of_range": 1,
    "non_icao_address": 1, "military": 1, "interesting": 1, "pia": 1, "ladd": 1, "vehicle": 1,
    "helicopter": 1, "unknown_type": 1, "non_airline_type": 1, "no_airline_callsign": 1, "tisb": 1,
    "outside_ground_fence": 1, "outside_air_fence": 1, "duplicate": 5,
}


def _record(n, icao24, t_ms, point, **meta):
    return {
        "schema_version": 1, "event_id": f"s{n:06d}", "source": "synthetic", "license": "synthetic",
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
    """JSON lines without run_id and received_ms; replay adds both."""
    n = 0

    def make(icao24, t_ms, point, **meta):
        nonlocal n
        n += 1
        return _record(n, icao24, t_ms, point, **meta)

    normal = []
    for i in range(POINTS):
        t = T0 + i * 2000
        normal.append(make("00aa01", t, _air(i)))
        normal.append(make("00aa02", t, _air(i, lat=50.0400), type_code="A359", callsigns=["TST202"],
                           registration="ZZ-WIDE"))
        normal.append(make("00aa03", t, _ground(i), type_code="E190", callsigns=["TST303"],
                           registration="ZZ-RJET"))
    lines = [json.dumps(r) for r in normal]
    # repeated: same aircraft and time, new event
    lines += [json.dumps({**normal[i], "event_id": f"dup{i:03d}"}) for i in range(0, 50, 10)]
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
