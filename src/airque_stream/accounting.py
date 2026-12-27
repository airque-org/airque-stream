"""Compare what came out with what the rules say should come out. No Kafka in here."""
from __future__ import annotations

import hashlib
import json
import time
from collections import Counter, OrderedDict, defaultdict

from .config import Config
from .rules.pipeline import apply
from .schemas import AuditV1, DlqV1, StateV1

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


class Ledger:
    """Reconcile while reading. Raw and output may arrive in either order.

    Keeps ids and content digests, never the records. remember_s=None remembers matches for ever.
    """

    def __init__(self, cfg: Config, key: bytes, remember_s: float | None = None, clock=time.time):
        self.cfg, self.key, self.remember_s, self.clock = cfg, key, remember_s, clock
        self._seen = defaultdict(set)
        self._expected = OrderedDict()   # id -> (digest, since): no output yet
        self._early = OrderedDict()      # id -> (digest, since): output before its raw record
        self._done = OrderedDict()       # id -> (digest, since)
        self._raw = self._duplicates = self._conflicts = self._raw_duplicates = self._mismatched = 0
        self._kinds, self._reasons = Counter(), defaultdict(Counter)

    def raw(self, line: str | None, raw_ref: str) -> None:
        self._forget()
        self._raw += 1
        out = apply(self.cfg, self.key, self._seen, line, raw_ref)
        record = json.loads(out.model_dump_json())
        oid, digest = output_id(record), _digest(TOPIC_OF[type(out)], record)
        if oid in self._expected or oid in self._done:
            self._raw_duplicates += 1
        elif oid in self._early:
            self._match(oid, digest, self._early.pop(oid)[0])
        else:
            self._expected[oid] = digest, self.clock()

    def output(self, topic: str, record: dict) -> None:
        self._forget()
        oid, digest = output_id(record), _digest(topic, record)
        known = self._done.get(oid) or self._early.get(oid)
        if known:
            self._duplicates += 1
            self._conflicts += known[0] != digest
            return
        self._kinds[topic] += 1
        if "reason" in record:
            self._reasons[topic][record["reason"]] += 1
        if oid in self._expected:
            self._match(oid, self._expected.pop(oid)[0], digest)
        else:
            self._early[oid] = digest, self.clock()

    def _match(self, oid, expected: str, actual: str) -> None:
        self._mismatched += expected != actual
        self._done[oid] = actual, self.clock()

    def _forget(self) -> None:
        if self.remember_s is None:
            return
        limit = self.clock() - self.remember_s
        while self._done and next(iter(self._done.values()))[1] < limit:
            self._done.popitem(last=False)

    def oldest_missing_s(self) -> float:
        return self.clock() - next(iter(self._expected.values()))[1] if self._expected else 0.0

    def report(self) -> dict:
        waiting = len(self._expected)
        return {"raw": self._raw, "state": self._kinds["state"], "dlq": self._kinds["dlq"],
                "audit": self._kinds["audit"], "dlq_reasons": dict(self._reasons["dlq"]),
                "audit_reasons": dict(self._reasons["audit"]), "duplicates": self._duplicates,
                "conflicts": self._conflicts, "raw_duplicates": self._raw_duplicates,
                # A wrong output is both: the right one is missing and this one was not expected.
                "missing": self._mismatched + (waiting if self.remember_s is None else 0),
                "unexpected": self._mismatched + len(self._early), "in_flight": waiting}
