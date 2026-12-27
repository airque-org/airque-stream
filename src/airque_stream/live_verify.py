"""Reconcile a live run while it runs: its records are gone within minutes.

Start this before `live`. The expected outputs come from the same rules the job runs, so this finds
lost, repeated and misrouted records, not a wrong rule. Identities stay in memory; only counts are printed.
"""
from __future__ import annotations

import json
import time
from collections import Counter, OrderedDict, deque
from statistics import median
from typing import Iterable

from . import privacy_scan
from .accounting import Ledger, step_violations
from .config import DEMO_KEY, Config, ConfigError
from .live import _describe
from .rules.pipeline import FATAL_REASONS

TOPICS = ("raw", "state", "dlq", "audit", "status")
REMEMBER_S = 900       # matched ids and the last point of a segment
MISSING_S = 60         # an output, or the balance after "ended", may take this long
SILENT_S = 60          # without a heartbeat for this long, `live` is gone
SETTLE_S = 5           # anything extra must show up after the balance
START_S = 600          # `live` must be started within this


class LiveVerifier:
    def __init__(self, cfg: Config, key: bytes, clock=time.time):
        self.cfg, self.clock = cfg, clock
        self.ledger = Ledger(cfg, key, remember_s=REMEMBER_S, clock=clock)
        self.run_id = None
        self.ended = None                  # the "ended" heartbeat from the raw topic
        self._ended_at = self._balanced_at = self._problem = None
        self._heard = clock()
        self._status_ended = False
        self._runs = set()                 # run_ids of the raw records
        self._identities = {kind: set() for kind in ("icao24", "callsign", "registration")}
        self._public = set()               # tokens of everything public, event ids apart
        self._leaked = {kind: set() for kind in (*self._identities, "hex6_shaped_tokens")}
        self._last = OrderedDict()         # segment_id -> (state, since)
        self.steps = self.max_in_flight = self.stales = 0
        self._status = None
        self.age_ms = deque(maxlen=100_000)   # state received here - t_ms

    def feed(self, name: str, partition: int, offset: int, key: str | None, value: str | None) -> None:
        if name == "raw":
            self._raw(value, f"raw-{partition}-{offset}")
        elif name == "status":
            record = json.loads(value)
            self._publish(record, key)
            self._status_ended |= record["run_id"] == self.run_id and record["status"] == "ended"
        else:
            self._output(name, key, json.loads(value))
        self.max_in_flight = max(self.max_in_flight, self.ledger.report()["in_flight"])

    def _raw(self, value, raw_ref) -> None:
        try:
            record = json.loads(value)
            record = record if isinstance(record, dict) else {}
        except (ValueError, TypeError, RecursionError):
            record = {}
        self.ledger.raw(value, raw_ref)
        if record.get("control") != "status":
            self._runs.add(record.get("run_id"))
            for kind, found in privacy_scan.identifiers([value]).items():
                new = found - self._identities[kind]
                self._leaked[kind] |= new & self._public   # it was public before we knew whose it is
                self._identities[kind] |= new
            return
        self._heard = self.clock()
        if self.run_id is None:
            if (record.get("detail"), record.get("records_sent")) != ("starting", 0):
                self._problem = "`live` had already started: start live-verify first"
            self.run_id = record.get("run_id")
        elif record.get("run_id") != self.run_id:
            self._problem = "a second `live` is sending"
        if record.get("status") == "stale" and self._status != "stale" and record.get("detail") != "starting":
            self.stales += 1
        self._status = record.get("status")
        if self._status == "ended":
            self.ended, self._ended_at = record, self.clock()

    def _publish(self, record: dict, key) -> None:
        """Only what is new is compared, so the cost does not grow with the length of the run."""
        # An event_id differs in every record and cannot be an identity: checked, not kept.
        once = privacy_scan.tokens([record.get("event_id")])
        new = privacy_scan.tokens([{k: v for k, v in record.items() if k != "event_id"}, key]) - self._public
        for kind, known in self._identities.items():
            self._leaked[kind] |= (new | once) & known
        self._leaked["hex6_shaped_tokens"] |= {t for t in new | once if privacy_scan.HEX6.fullmatch(t)}
        self._public |= new

    def _output(self, name, key, record) -> None:
        first = self.ledger.output(name, record)
        if name != "state":
            return
        self._publish(record, key)
        if not first:
            return
        now = self.clock()
        self.age_ms.append(round(now * 1000 - record["t_ms"]))
        previous = self._last.pop(record["segment_id"], None)
        if previous:
            self.steps += step_violations(self.cfg, [previous[0], record])
        self._last[record["segment_id"]] = record, now
        while now - next(iter(self._last.values()))[1] > REMEMBER_S:
            self._last.popitem(last=False)

    def leaks(self) -> dict[str, int]:
        return {kind: len(found) for kind, found in self._leaked.items()}

    def failure(self) -> str | None:
        """What can no longer become right."""
        report = self.ledger.report()
        if self._problem:
            return self._problem
        if self.run_id and self._runs - {self.run_id}:
            return "raw records of another run"
        if report["mismatched"] or report["conflicts"]:
            return "an output differs from what the rules give"
        if report["raw_duplicates"]:
            return "the input repeats an event_id"
        if self.ledger.oldest_missing_s() > MISSING_S:
            return f"an output has been missing for more than {MISSING_S} s"
        if self.ledger.oldest_early_s() > MISSING_S:
            return "an output without an input"
        if self.steps:
            return "neighbouring points in one segment break the step rule"
        if any(reason in report["dlq_reasons"] for reason in FATAL_REASONS):
            return "the job reported a program or setup error"
        if any(self._leaked.values()):
            return "real identity found in the public output"
        if self.ended and self.ended.get("detail") == "error":
            return "`live` stopped with an error"
        if self.ended and self.clock() - self._ended_at > MISSING_S and not self._balanced():
            return f"not balanced {MISSING_S} s after `live` ended"
        if self.run_id and not self.ended and self.clock() - self._heard > SILENT_S:
            return f"no heartbeat for {SILENT_S} s: `live` is gone"
        return None

    def _balanced(self) -> bool:
        r = self.ledger.report()
        # records_sent: "ended" may overtake records on other partitions.
        return bool(self.ended and self._status_ended and r["raw"] == self.ended.get("records_sent")
                    and r["raw"] == r["state"] + r["dlq"] + r["audit"] and not r["in_flight"] and not r["unexpected"])

    def done(self) -> bool:
        if not self._balanced():
            self._balanced_at = None
            return False
        if self._balanced_at is None:
            self._balanced_at = self.clock()
        return self.clock() - self._balanced_at >= SETTLE_S

    def lines(self) -> list[str]:
        r = self.ledger.report()
        late = r["dlq_reasons"].get("late", 0)
        ages = f"median {median(self.age_ms):g}, max {max(self.age_ms):g}" if self.age_ms else "none"
        early = r["unexpected"] - r["mismatched"]
        return [f"raw = state + dlq + audit + in flight + waiting for a later point - output read before its "
                f"input : {r['raw']} = {r['state']} + {r['dlq']} + {r['audit']} + {r['in_flight']} + "
                f"{r['buffered']} - {early}",
                f"dead letters {dict(Counter(r['dlq_reasons']))}, dropped {dict(Counter(r['audit_reasons']))}",
                f"late: {late} ({late / (r['raw'] or 1):.2%}), control messages: {r['controls']}, "
                f"source outages: {self.stales}",
                f"duplicates removed: {r['duplicates']}, conflicts: {r['conflicts']}, missing: {r['missing']}, "
                f"unexpected: {r['unexpected']}, most in flight: {self.max_in_flight}",
                f"step rule violations: {self.steps}, identity leaks: {self.leaks()}",
                f"state received - t ms: {ages}"]


def follow(verifier: LiveVerifier, stream: Iterable, minutes: float | None, out=print) -> str | None:
    """Feed the verifier until the run is complete (None) or has failed (the reason).

    `stream` yields (topic name, partition, offset, key, value), and None when nothing is waiting.
    """
    clock = verifier.clock
    began = reported = clock()
    for message in stream:
        if message:
            verifier.feed(*message)
        if problem := verifier.failure():
            return problem
        if verifier.done():
            return None if verifier.ledger.report()["raw"] else "the run has no records"
        now = clock()
        if minutes is not None and now - began > minutes * 60:
            return f"not complete after {minutes:g} minutes"
        if verifier.run_id is None and now - began > START_S:
            return "no heartbeat of a `live` run"
        if now - reported >= 60:
            reported = now
            out(verifier.lines()[0])
    return "the input ended"


def live_verify(cfg: Config, minutes: float | None = None, *, clock=time.time, out=None) -> int:
    """Returns the exit code: 0 only for a complete run that balances."""
    from . import kafka_io

    out = out or (lambda line: print(line, flush=True))
    try:
        if not cfg.source.kind.startswith("live-"):
            raise ConfigError("`live-verify` needs a live-* source")
        key = cfg.pseudonym_key()
        if key == DEMO_KEY:
            raise ConfigError("the public demo key must not be used on real data")
        verifier = LiveVerifier(cfg, key, clock)
        stream = kafka_io.follow_end(cfg.kafka.bootstrap, {cfg.topic(name): name for name in TOPICS})
        out("ready")
        problem = follow(verifier, stream, minutes, out)
        for line in verifier.lines():
            out(line)
    except BaseException as error:   # an unfinished check never passes
        out(f"FAIL: live-verify error: {_describe(error)}")
        return 1
    out(f"FAIL: {problem}" if problem else "PASS: the live run balances, every output equals the rules', "
        "no identity found")
    return 1 if problem else 0
