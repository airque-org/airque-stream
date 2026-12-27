"""The rules in order. run_local, verify and the Flink job use the same screen() and track.step().

Every input record ends in exactly one place, so raw = state + dlq + audit. Control messages are not
input records.
"""
from __future__ import annotations

import json
from collections import Counter
from dataclasses import dataclass, field
from typing import Iterable

from ..adapters.replay import stamp
from ..config import DEMO_KEY, Config
from ..schemas import AuditV1, ControlV1, DlqV1, RawV1, SourceStatusV1, StateV1
from . import geofence, privacy, track
from .source_status import replay_statuses
from .validate import identity, validate


# Either of these in a run means a program or setup error; verify fails on them.
FATAL_REASONS = ("demo_key_real_data", "internal_error")


def screen(cfg: Config, line: str | None, raw_ref: str | None = None,
           demo_key: bool = False) -> RawV1 | ControlV1 | SourceStatusV1 | DlqV1 | AuditV1:
    """Stateless rules: validate, privacy, geofence. RawV1 and ControlV1 results go on to the track."""
    try:
        record = validate(line, raw_ref)
        if isinstance(record, (DlqV1, ControlV1, SourceStatusV1)):
            return record
        if demo_key and record.source != "synthetic":
            return DlqV1(run_id=record.run_id, event_id=record.event_id, reason="demo_key_real_data",
                         raw=line, raw_ref=raw_ref)
        reason = (privacy.exclusion_reason(record) or geofence.geofence_reason(cfg.airport, record)
                  or _stale_position(cfg, record))
        if reason:
            return AuditV1(run_id=record.run_id, event_id=record.event_id, reason=reason)
        return record
    except Exception:   # one bad record must not stop the job
        run_id, event_id = identity(line)
        return DlqV1(run_id=run_id, event_id=event_id, reason="internal_error", raw=ascii(line), raw_ref=raw_ref)


def _stale_position(cfg: Config, record: RawV1) -> str | None:
    """A position older than a segment may bridge is not news. Only live records say their age."""
    point, gap = record.point, cfg.rules.max_gap_ms
    if point.position_age_ms is not None and point.position_age_ms > (gap.ground if point.ground else gap.air):
        return "stale_position"
    return None


def partition_key(record, kafka_key: str | None, raw_ref: str) -> str:
    """The Flink key of a screen() result. Points and controls of one aircraft share its state.

    Everything else holds no state, so any key gives the same result: spread it over the subtasks.
    """
    if isinstance(record, (RawV1, ControlV1)):
        return "|".join(track.state_key(record))
    if isinstance(record, SourceStatusV1):
        return "status"   # one subtask, so heartbeats stay in order
    return kafka_key or raw_ref


def apply(cfg: Config, key: bytes, tracks: dict, line: str | None, raw_ref: str | None = None):
    """All rules for one input line. `tracks` maps track.state_key() to its TrackState.

    Returns (what screen() made of the line, the records that can be let out now).
    """
    record = screen(cfg, line, raw_ref, demo_key=key == DEMO_KEY)
    if isinstance(record, SourceStatusV1):   # passed on to the status topic, not an input record
        return record, []
    if isinstance(record, ControlV1):
        which = track.state_key(record)
        state = tracks.pop(which, None) if record.control == "end" else tracks.get(which)
        return record, [] if state is None else track.flush(cfg, key, state)
    if isinstance(record, RawV1):
        state = tracks.setdefault(track.state_key(record), track.TrackState())
        return record, track.step(cfg, key, state, record, line)
    return record, [record]


def process(cfg: Config, key: bytes, items: Iterable[tuple[str, str | None]]):
    """apply() over (line, raw_ref) pairs, yielding states, dead letters, audit records and statuses.

    The one loop of run_local and stream_local. When the input ends, the held points are let out.
    """
    tracks: dict = {}
    for line, raw_ref in items:
        record, outputs = apply(cfg, key, tracks, line, raw_ref)
        if isinstance(record, SourceStatusV1):
            yield record
        yield from outputs
    for state in tracks.values():   # nothing will push the last points out
        yield from track.flush(cfg, key, state)


@dataclass
class Result:
    states: list[StateV1] = field(default_factory=list)
    dlq: list[DlqV1] = field(default_factory=list)
    audit: list[AuditV1] = field(default_factory=list)
    source_status: list[SourceStatusV1] = field(default_factory=list)

    @property
    def dropped(self) -> dict[str, int]:
        """Count per reason, dead letters and intentional drops together."""
        return dict(sorted(Counter(r.reason for r in (*self.dlq, *self.audit)).items()))


def run_local(cfg: Config, raw_records: Iterable, key: bytes | None = None, *,
              run_id: str | None = None) -> Result:
    """Apply the rules in-process. Items are JSON lines, (line, raw_ref) pairs, dicts or RawV1 objects.

    With run_id, every item is first stamped with it and with received_ms, as a replay does. Slice
    files and the synthetic sample carry neither, so they need it.
    """
    key = key or cfg.pseudonym_key()
    result, lines = Result(), []
    sinks = {StateV1: result.states, DlqV1: result.dlq, AuditV1: result.audit}

    def items():
        for item in raw_records:
            item, raw_ref = item if isinstance(item, tuple) else (item, None)
            if isinstance(item, (RawV1, ControlV1)):
                item = item.model_dump_json()
            elif isinstance(item, dict):
                item = json.dumps(item)
            if run_id is not None:
                ((_, item, _),) = stamp([item], run_id)
            lines.append(item)
            yield item, raw_ref

    for out in process(cfg, key, items()):
        if type(out) in sinks:   # statuses are worked out from the lines below
            sinks[type(out)].append(out)
    result.source_status = replay_statuses(lines, cfg.airport.icao, cfg.source.stale_after_ms)
    return result
