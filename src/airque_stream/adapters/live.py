"""One request to a live feed, turned into raw records (without run_id and event_id).

Nothing here may put a response, an identity, a position or the key into an error or a log: our own
errors carry a kind and a status code only.
"""
from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from math import ceil
from typing import Callable

from ..rules.geofence import great_circle_m

TIMEOUT_S, CONNECT_TIMEOUT_S = 10, 5
MAX_BODY = 8 * 1024 * 1024      # a few thousand aircraft are well below this
MAX_SKEW_MS = 30_000            # the source's `now` against this clock
FORGET_AFTER_S = 24 * 3600
REFUSED = (400, 401, 403, 404)  # these count against the limit too: asking again gets the address banned


class SourceError(RuntimeError):
    """The source refuses us. No retry."""

    def __init__(self, status: int):
        super().__init__(f"http {status}")
        self.status = status


class BodyTooLarge(RuntimeError):
    pass


@dataclass(frozen=True)
class Provider:
    name: str
    license: str
    min_interval_s: float
    default_interval_s: float
    template: str

    def url(self, lat: float, lon: float, nm: int) -> str:
        return self.template.format(lat=lat, lon=lon, nm=nm)


PROVIDERS = {
    "live-adsbfi": Provider("adsb.fi", "adsb.fi-personal-noncommercial", 2, 5,
                            "https://opendata.adsb.fi/api/v3/lat/{lat}/lon/{lon}/dist/{nm}"),
    "live-adsblol": Provider("adsb.lol", "ODbL-1.0", 10, 180, "https://api.adsb.lol/v2/point/{lat}/{lon}/{nm}"),
}


@dataclass
class Poll:
    records: list[dict] = field(default_factory=list)
    status: int | None = None          # HTTP status, None without a response
    latency_ms: int = 0
    retry_after_s: float | None = None
    no_position: int = 0
    detail: str | None = None          # None: a valid response
    skew_ms: int | None = None         # source clock minus this clock


def radius_nm(airport) -> int:
    """The smallest circle round the air fence's centre that covers both fences."""
    air, ground = airport.air, airport.ground
    reach = great_circle_m(ground.lon, ground.lat, air.lon, air.lat) + ground.radius_m
    return ceil(max(air.radius_m, reach) / 1852)


def user_agent() -> str:
    from importlib.metadata import PackageNotFoundError, version

    try:
        return f"airque-stream/{version('airque-stream')}"
    except PackageNotFoundError:
        return "airque-stream/dev"


def http_get(url: str, headers: dict, timeout: float = TIMEOUT_S):
    """(status, headers, body). Redirects are not followed: they could take the key elsewhere."""
    import httpx

    deadline = time.monotonic() + timeout   # httpx limits each step, not the whole request
    with httpx.stream("GET", url, headers=headers, follow_redirects=False,
                      timeout=httpx.Timeout(timeout, connect=CONNECT_TIMEOUT_S)) as response:
        if response.status_code != 200:   # only the status and the headers matter
            return response.status_code, response.headers, b""
        chunks, size = [], 0
        for chunk in response.iter_bytes():
            chunks.append(chunk)
            size += len(chunk)
            if size > MAX_BODY:
                raise BodyTooLarge
            if time.monotonic() > deadline:
                raise TimeoutError
        return response.status_code, response.headers, b"".join(chunks)


def _number(value) -> float | None:
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _text(value) -> str | None:
    return value.strip() or None if isinstance(value, str) else None


class LiveAdapter:
    def __init__(self, cfg, transport: Callable | None = None, clock=time.time):
        self.provider = PROVIDERS[cfg.source.kind]
        self.transport, self.clock = transport or http_get, clock
        centre = cfg.airport.air
        self.url = self.provider.url(centre.lat, centre.lon, radius_nm(cfg.airport))
        self.headers = {"User-Agent": user_agent()}
        key = os.environ.get("ADSBLOL_API_KEY")
        if key and cfg.source.kind == "live-adsblol":
            self.headers["x-api-key"] = key
        self._aircraft: dict[str, dict] = {}   # what earlier responses said about each aircraft

    def poll(self) -> Poll:
        began = self.clock()
        try:
            status, headers, body = self.transport(self.url, dict(self.headers), TIMEOUT_S)
        except Exception as error:   # its message may carry the URL or the header: keep the type only
            return Poll(latency_ms=round((self.clock() - began) * 1000), detail=type(error).__name__)
        now = self.clock()
        poll = Poll(status=status, latency_ms=round((now - began) * 1000))
        if status in REFUSED or 300 <= status < 400:
            raise SourceError(status)
        if status != 200:
            poll.detail = f"http {status}"
            if status == 429:
                poll.retry_after_s = self._retry_after(headers)
            return poll
        try:
            document = json.loads(body)
            source_now, aircraft = _number(document["now"]), document["ac"]
            if source_now is None or not isinstance(aircraft, list):
                raise ValueError
        except (ValueError, KeyError, TypeError, RecursionError):
            poll.detail = "bad response"
            return poll
        if not 1e12 <= source_now < 1e13:
            poll.detail = "unexpected now"
            return poll
        poll.skew_ms = round(source_now - now * 1000)
        if abs(poll.skew_ms) > MAX_SKEW_MS:
            poll.detail = "source clock off"
            return poll
        self._forget(now)
        for entry in aircraft:
            record = self._record(entry, round(source_now), round(now * 1000))
            if record is None:
                poll.no_position += 1
            else:
                poll.records.append(record)
        return poll

    @staticmethod
    def _retry_after(headers) -> float | None:
        for name, value in headers.items():
            if name.lower() == "retry-after":
                try:
                    return max(0.0, float(value))
                except ValueError:
                    return None
        return None

    def _forget(self, now: float) -> None:
        for icao in [i for i, a in self._aircraft.items() if now - a["seen"] > FORGET_AFTER_S]:
            del self._aircraft[icao]

    def _meta(self, icao: str, entry: dict, now: float) -> dict:
        """Single responses often lack a callsign or a type, so the facts are collected."""
        known = self._aircraft.setdefault(icao, {"callsigns": set(), "db_flags": 0, "category": None,
                                                 "type_code": None, "registration": None})
        known["seen"] = now
        if callsign := _text(entry.get("flight")):
            known["callsigns"].add(callsign)
        if isinstance(entry.get("dbFlags"), int):
            known["db_flags"] |= entry["dbFlags"]
        if category := _text(entry.get("category")):
            known["category"] = max(known["category"] or "", category)
        for name, source in (("type_code", "t"), ("registration", "r")):
            known[name] = _text(entry.get(source)) or known[name]
        return {"type_code": known["type_code"], "db_flags": known["db_flags"], "category": known["category"],
                "callsigns": sorted(known["callsigns"]), "registration": known["registration"]}

    def _record(self, entry, source_now: int, received_ms: int) -> dict | None:
        """None without a usable address or position. Other bad values are left for validate()."""
        icao = _text(entry.get("hex")) if isinstance(entry, dict) else None
        if not icao:
            return None
        icao = icao.lower()
        meta = self._meta(icao, entry, received_ms / 1000)
        lat, lon, age = (_number(entry.get(name)) for name in ("lat", "lon", "seen_pos"))
        if lat is None or lon is None or age is None or not 0 <= age < 1e9:
            return None
        altitude = entry.get("alt_baro")
        ground = altitude == "ground"
        heading = entry.get("true_heading") if ground else None
        rate = entry.get("baro_rate")
        return {"schema_version": 1, "source": self.provider.name, "license": self.provider.license,
                "icao24": icao, "t_ms": source_now - round(age * 1000), "received_ms": received_ms,
                "now_ms": source_now, "meta": meta,
                "point": {"lat": lat, "lon": lon, "ground": ground,
                          "alt_baro_ft": None if ground else altitude, "geom_alt_ft": entry.get("alt_geom"),
                          "gs_kt": entry.get("gs"), "track_deg": entry.get("track") if heading is None else heading,
                          "vert_rate_fpm": entry.get("geom_rate") if rate is None else rate, "flags": 0,
                          "position_source": entry.get("type"), "position_age_ms": round(age * 1000)}}
