"""The five rules in order. run_local, verify and the Flink job all use screen() and finish().

Every input line ends in exactly one place, so raw = state + dlq + audit.
"""
from __future__ import annotations

import json
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Iterable

from ..adapters.replay import stamp
from ..config import DEMO_KEY, Config
from ..schemas import AuditV1, DlqV1, RawV1, StateV1
from . import dedupe, geofence, privacy
from .normalize import normalize
from .validate import identity, validate


# Either of these in a run means a program or setup error; verify fails on them.
FATAL_REASONS = ("demo_key_real_data", "internal_error")


def screen(cfg: Config, line: str | None, raw_ref: str | None = None,
           demo_key: bool = False) -> RawV1 | DlqV1 | AuditV1:
    """Stateless rules: validate, privacy, geofence. A RawV1 result goes on to finish()."""
    try:
        record = validate(line, raw_ref)
        if isinstance(record, DlqV1):
            return record
        if demo_key and record.source != "synthetic":
            return DlqV1(run_id=record.run_id, event_id=record.event_id, reason="demo_key_real_data",
                         raw=line, raw_ref=raw_ref)
        reason = privacy.exclusion_reason(record) or geofence.geofence_reason(cfg.airport, record)
        if reason:
            return AuditV1(run_id=record.run_id, event_id=record.event_id, reason=reason)
        return record
    except Exception:   # one bad record must not stop the job
        run_id, event_id = identity(line)
        return DlqV1(run_id=run_id, event_id=event_id, reason="internal_error", raw=ascii(line), raw_ref=raw_ref)


def finish(cfg: Config, key: bytes, seen, record: RawV1) -> StateV1 | AuditV1:
    """Stateful rule (dedupe, `seen` belongs to dedupe.state_key(record)) and conversion."""
    if not dedupe.step(seen, record):
        return AuditV1(run_id=record.run_id, event_id=record.event_id, reason="duplicate")
    return normalize(cfg.airport, key, record)


def apply(cfg: Config, key: bytes, seen, line: str | None, raw_ref: str | None = None):
    """All rules for one input line. `seen` maps dedupe.state_key() to the times already kept."""
    out = screen(cfg, line, raw_ref, demo_key=key == DEMO_KEY)
    if isinstance(out, RawV1):
        out = finish(cfg, key, seen[dedupe.state_key(out)], out)
    return out


@dataclass
class Result:
    states: list[StateV1] = field(default_factory=list)
    dlq: list[DlqV1] = field(default_factory=list)
    audit: list[AuditV1] = field(default_factory=list)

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
    result, seen = Result(), defaultdict(set)
    for item in raw_records:
        item, raw_ref = item if isinstance(item, tuple) else (item, None)
        if isinstance(item, RawV1):
            item = item.model_dump_json()
        elif isinstance(item, dict):
            item = json.dumps(item)
        if run_id is not None:
            ((_, item, _),) = stamp([item], run_id)
        out = apply(cfg, key, seen, item, raw_ref)
        {StateV1: result.states, DlqV1: result.dlq, AuditV1: result.audit}[type(out)].append(out)
    return result
