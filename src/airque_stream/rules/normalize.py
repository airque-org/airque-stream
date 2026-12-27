"""Rule 5: convert to metric units and replace the identity with a daily pseudonym."""
from __future__ import annotations

import hashlib
import hmac
from datetime import datetime
from zoneinfo import ZoneInfo

from ..config import DEMO_KEY, Airport
from ..schemas import RawV1, StateV1
from .privacy import CLASS_OF

FT, KT = 0.3048, 1852 / 3600
METHOD_ID = "passthrough-units-v1"
# readsb trace flags
STALE, GEOMETRIC_ALTITUDE = 1, 8


def pseudonym(key: bytes, airport: Airport, icao24: str, t_ms: int) -> str:
    """AIRPORT-YYYYMMDD-A<12 digits>: stable within one local day, unlinkable across days."""
    day = datetime.fromtimestamp(t_ms / 1000, ZoneInfo(airport.timezone)).strftime("%Y%m%d")
    digest = hmac.new(key, f"{airport.icao}|{day}|{icao24}".encode(), hashlib.sha256).digest()
    return f"{airport.icao}-{day}-A{int.from_bytes(digest[:8], 'big') % 10**12:012d}"


def normalize(airport: Airport, key: bytes, record: RawV1) -> StateV1:
    if key == DEMO_KEY and record.source != "synthetic":
        raise ValueError("the public demo key must not be used on real data")
    point = record.point
    geometric_column = bool(point.flags & GEOMETRIC_ALTITUDE)
    baro, geom = point.alt_baro_ft, point.geom_alt_ft
    if geometric_column:   # the altitude column holds a geometric altitude, not a pressure one
        baro, geom = None, geom if geom is not None else baro
    if point.ground:
        height, reference = None, "unknown"
    elif geom is not None:
        height, reference = round(geom * FT, 2), "wgs84_ellipsoid"
    else:
        height, reference = round(baro * FT, 2), "pressure"
    flags = []
    # A stale flag only marks the first position after a signal gap. The position is observed.
    if point.flags & STALE:
        flags.append("after_signal_gap")
    aircraft_id = pseudonym(key, airport, record.icao24, record.t_ms)
    return StateV1(
        run_id=record.run_id,
        event_id=record.event_id,
        airport=airport.icao,
        aircraft_id=aircraft_id,
        aircraft_class=CLASS_OF[record.meta.type_code],
        type_code=record.meta.type_code,
        segment_id=f"{aircraft_id}-S001",   # gap splitting is Phase 2
        t_ms=record.t_ms,
        lon_deg=point.lon,
        lat_deg=point.lat,
        surface="ground" if point.ground else "air",
        height_source_m=height,
        height_source_reference=reference,
        heading_deg_true=None if point.track_deg is None else point.track_deg % 360,
        ground_speed_mps=None if point.gs_kt is None else round(point.gs_kt * KT, 3),
        provenance="simulated" if record.source == "synthetic" else "observed",
        method_id=METHOD_ID,
        vertical_rate_mps=None if point.vert_rate_fpm is None else round(point.vert_rate_fpm * FT / 60, 3),
        source=record.source,
        received_ms=record.received_ms,
        quality_flags=flags,
    )
