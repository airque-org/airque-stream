"""Rules 5-8, per (run_id, aircraft): drop repeats, reject late points, sort, cut segments.

The watermark is the aircraft's own: newest t_ms seen minus max_disorder_ms. It depends only on the
order of that aircraft's records, so partitions, parallelism and restarts do not change the result.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field

from ..config import Config
from ..schemas import AuditV1, ControlV1, DlqV1, RawV1, StateV1
from .geofence import great_circle_m
from .normalize import local_day, normalize

# Great-circle distance here, a flat approximation in the consumer's check: keep a margin.
DISTANCE_MARGIN = 1.01


@dataclass
class LastPoint:
    t_ms: int
    lat: float
    lon: float
    ground: bool
    day: str
    segment_t_ms: int


@dataclass
class TrackState:
    max_t_ms: int | None = None              # newest time seen
    released_t_ms: int | None = None         # time of the last point let out
    buffer: dict[int, str] = field(default_factory=dict)   # t_ms -> RawV1 as JSON
    last: LastPoint | None = None            # the last point let out


def state_key(record: RawV1 | ControlV1) -> tuple[str, str]:
    """A second replay (new run_id) starts empty."""
    return record.run_id, record.icao24


def step(cfg: Config, key: bytes, state: TrackState, record: RawV1, line: str) -> list[StateV1 | DlqV1 | AuditV1]:
    """Take one record. Returns what can be let out now: often nothing, sometimes several points."""
    t, disorder = record.t_ms, cfg.rules.max_disorder_ms
    if t in state.buffer or t == state.released_t_ms:
        return [AuditV1(run_id=record.run_id, event_id=record.event_id, reason="duplicate")]
    if ((state.max_t_ms is not None and t < state.max_t_ms - disorder)
            or (state.released_t_ms is not None and t < state.released_t_ms)):
        return [DlqV1(run_id=record.run_id, event_id=record.event_id, reason="late", raw=line)]
    state.buffer[t] = record.model_dump_json()
    state.max_t_ms = t if state.max_t_ms is None else max(state.max_t_ms, t)
    return _release(cfg, key, state, state.max_t_ms - disorder)


def flush(cfg: Config, key: bytes, state: TrackState) -> list[StateV1]:
    """Let out every buffered point, in time order."""
    return _release(cfg, key, state, None)


def _release(cfg, key, state, before) -> list[StateV1]:
    out = []
    for t in sorted(state.buffer):
        if before is not None and t >= before:
            break
        out.append(_emit(cfg, key, state, RawV1.model_validate_json(state.buffer.pop(t))))
    return out


def _emit(cfg: Config, key: bytes, state: TrackState, record: RawV1) -> StateV1:
    point, previous = record.point, state.last
    day = local_day(cfg.airport, record.t_ms)
    flags = []
    if previous:
        dt, rules = record.t_ms - previous.t_ms, cfg.rules
        if day != previous.day:
            flags.append("segment_day")
        if point.ground != previous.ground:
            flags.append("segment_surface")
        elif dt > (rules.max_gap_ms.ground if point.ground else rules.max_gap_ms.air):
            flags.append("segment_gap")
        speed = rules.max_step.ground_mps if point.ground and previous.ground else rules.max_step.air_mps
        distance = great_circle_m(point.lon, point.lat, previous.lon, previous.lat)
        # Marked, not dropped: there is no telling which of the two points is wrong.
        if distance * DISTANCE_MARGIN > rules.max_step.tolerance_m + speed * dt / 1000:
            flags.append("position_jump")
    segment = previous.segment_t_ms if previous and not flags else record.t_ms
    state.last = LastPoint(record.t_ms, point.lat, point.lon, point.ground, day, segment)
    state.released_t_ms = record.t_ms
    return normalize(cfg.airport, key, record, segment, flags)


def dump(state: TrackState) -> str:
    return json.dumps(asdict(state))


def load(text: str | None) -> TrackState:
    if text is None:
        return TrackState()
    data = json.loads(text)
    data["buffer"] = {int(t): record for t, record in data["buffer"].items()}
    data["last"] = LastPoint(**data["last"]) if data["last"] else None
    return TrackState(**data)
