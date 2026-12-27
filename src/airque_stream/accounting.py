"""Compare what came out with what the rules say should come out. No Kafka in here."""
from __future__ import annotations

import hashlib
import json
import time
from collections import Counter, OrderedDict, defaultdict
from math import cos, hypot, radians

from .config import Config
from .rules.pipeline import apply
from .schemas import AuditV1, ControlV1, DlqV1, SourceStatusV1, StateV1

TOPIC_OF = {StateV1: "state", DlqV1: "dlq", AuditV1: "audit"}


def output_id(record: dict) -> tuple[str | None, str]:
    """(run_id, event_id), or the raw position for input that had no readable event_id."""
    return record.get("run_id"), record.get("event_id") or record.get("raw_ref")


def _digest(topic: str, record: dict) -> str:
    return hashlib.sha256(json.dumps([topic, record], sort_keys=True).encode()).hexdigest()


def dedupe_output(records: list[dict]) -> tuple[list[dict], int, int]:
    """(first record of each output_id, duplicates, copies whose content differs from the first)."""
    first, duplicates, conflicts = {}, 0, 0
    for record in records:
        kept = first.setdefault(output_id(record), record)
        if kept is not record:
            duplicates += 1
            conflicts += kept != record
    return list(first.values()), duplicates, conflicts


def segments(states: list[dict]) -> dict[str, list[dict]]:
    found = defaultdict(list)
    for state in states:
        found[state["segment_id"]].append(state)
    return {name: sorted(points, key=lambda s: s["t_ms"]) for name, points in found.items()}


def step_violations(cfg: Config, states: list[dict]) -> int:
    """Neighbours inside one segment that break the consumer's rule (Airport Operations Twin).

    Written apart from rules/track.py, with the flat distance the consumer uses.
    """
    gap, limit = cfg.rules.max_gap_ms, cfg.rules.max_step
    east_m = 111_320 * cos(radians(cfg.airport.ground.lat))
    bad = 0
    for points in segments(states).values():
        for a, b in zip(points, points[1:]):
            dt, ground = b["t_ms"] - a["t_ms"], b["surface"] == "ground"
            distance = hypot((b["lon_deg"] - a["lon_deg"]) * east_m, (b["lat_deg"] - a["lat_deg"]) * 110_540)
            speed = limit.ground_mps if ground else limit.air_mps
            bad += not (a["surface"] == b["surface"] and 0 < dt <= (gap.ground if ground else gap.air)
                        and distance <= limit.tolerance_m + speed * dt / 1000)
    return bad


class Ledger:
    """Reconcile while reading. Raw and output may arrive in either order.

    Keeps ids and content digests, never the records. remember_s=None remembers matches for ever.
    """

    def __init__(self, cfg: Config, key: bytes, remember_s: float | None = None, clock=time.time):
        self.cfg, self.key, self.remember_s, self.clock = cfg, key, remember_s, clock
        self._tracks = {}
        self._inputs = OrderedDict()     # id of every input record -> (None, since)
        self._expected = OrderedDict()   # id -> (digest, since): no output yet
        self._early = OrderedDict()      # id -> (digest, since): output before its raw record
        self._done = OrderedDict()       # id -> (digest, since)
        self._controls = 0
        self._raw = self._duplicates = self._conflicts = self._raw_duplicates = self._mismatched = 0
        self._kinds, self._reasons = Counter(), defaultdict(Counter)

    def raw(self, line: str | None, raw_ref: str) -> None:
        self._forget()
        record, outputs = apply(self.cfg, self.key, self._tracks, line, raw_ref)
        if isinstance(record, SourceStatusV1):
            return
        if isinstance(record, ControlV1):
            self._controls += 1
        else:
            self._raw += 1
            name = record.run_id, record.event_id or raw_ref
            self._raw_duplicates += name in self._inputs
            self._inputs[name] = None, self.clock()
        for out in outputs:
            self._expect(out)

    def _expect(self, out) -> None:
        record = json.loads(out.model_dump_json())
        oid, digest = output_id(record), _digest(TOPIC_OF[type(out)], record)
        if oid in self._early:
            self._match(oid, digest, self._early.pop(oid)[0])
        elif oid not in self._done:
            self._expected[oid] = digest, self.clock()

    def output(self, topic: str, record: dict) -> bool:
        """True the first time this output is seen."""
        self._forget()
        oid, digest = output_id(record), _digest(topic, record)
        known = self._done.get(oid) or self._early.get(oid)
        if known:
            self._duplicates += 1
            self._conflicts += known[0] != digest
            return False
        self._kinds[topic] += 1
        if "reason" in record:
            self._reasons[topic][record["reason"]] += 1
        if oid in self._expected:
            self._match(oid, self._expected.pop(oid)[0], digest)
        else:
            self._early[oid] = digest, self.clock()
        return True

    def _match(self, oid, expected: str, actual: str) -> None:
        self._mismatched += expected != actual
        self._done[oid] = actual, self.clock()

    def _forget(self) -> None:
        if self.remember_s is None:
            return
        limit = self.clock() - self.remember_s
        for seen in (self._done, self._inputs):
            while seen and next(iter(seen.values()))[1] < limit:
                seen.popitem(last=False)

    def oldest_missing_s(self) -> float:
        return self.clock() - next(iter(self._expected.values()))[1] if self._expected else 0.0

    def oldest_early_s(self) -> float:
        return self.clock() - next(iter(self._early.values()))[1] if self._early else 0.0

    def report(self) -> dict:
        waiting = len(self._expected)
        return {"raw": self._raw, "controls": self._controls, "state": self._kinds["state"], "dlq": self._kinds["dlq"],
                "audit": self._kinds["audit"], "dlq_reasons": dict(self._reasons["dlq"]),
                "audit_reasons": dict(self._reasons["audit"]), "duplicates": self._duplicates,
                "conflicts": self._conflicts, "raw_duplicates": self._raw_duplicates,
                "mismatched": self._mismatched,
                # A wrong output is both: the right one is missing and this one was not expected.
                "missing": self._mismatched + (waiting if self.remember_s is None else 0),
                "unexpected": self._mismatched + len(self._early), "in_flight": waiting,
                # Read, but held back until a later point, a control message or the end.
                "buffered": sum(len(track.buffer) for track in self._tracks.values())}
