"""Poll a live source into the raw topic. LiveSession sets the pace and writes the control messages
and heartbeats; it knows nothing about Kafka. run_live sends what it yields."""
from __future__ import annotations

import json
import os
import random
import signal
import time
import traceback
from collections import Counter, deque
from dataclasses import dataclass, field
from statistics import median
from typing import Callable, Iterator

from . import runs
from .adapters.live import LiveAdapter, Poll, SourceError
from .config import DEMO_KEY, Config, ConfigError
from .rules.source_status import SourceClock
from .schemas import ControlV1, SourceStatusV1

HEARTBEAT_S, REPORT_S = 10, 60
END_AFTER_S = 600                        # no new position for this long: forget the aircraft
RATE_LIMIT_S = (60, 120, 240, 300)       # 429 without Retry-After
BACKOFF_S, BACKOFF_MAX_S = 5, 300
ACK_TIMEOUT_S = 30


def _samples():
    return deque(maxlen=100_000)


@dataclass
class LiveStats:
    """Counts and times only, never anything about an aircraft."""
    requests: int = 0
    statuses: Counter = field(default_factory=Counter)   # HTTP status, or the kind of failure
    records: int = 0
    no_position: int = 0
    flushes: int = 0
    ends: int = 0
    stales: int = 0
    near_repeats: int = 0      # the same position again with a time less than 1 s apart
    latency_ms: deque = field(default_factory=_samples)
    interval_s: deque = field(default_factory=_samples)   # between the starts of two requests
    age_ms: deque = field(default_factory=_samples)       # received_ms - t_ms
    skew_ms: deque = field(default_factory=_samples)

    def lines(self) -> list[str]:
        def spread(values):
            return f"median {median(values):g}, min {min(values):g}, max {max(values):g}" if values else "none"

        return [f"requests {self.requests}, answers {dict(self.statuses)}",
                f"records sent {self.records}, without position {self.no_position}, flush {self.flushes}, "
                f"end {self.ends}, stale periods {self.stales}, near repeats {self.near_repeats}",
                f"response ms: {spread(self.latency_ms)}", f"request interval s: {spread(self.interval_s)}",
                f"received - t ms: {spread(self.age_ms)}", f"source clock - local ms: {spread(self.skew_ms)}"]


class LiveSession:
    def __init__(self, cfg: Config, adapter: LiveAdapter, clock=time.time, sleep=time.sleep):
        self.cfg, self.adapter, self.clock, self.sleep = cfg, adapter, clock, sleep
        self.run_id = runs.new_run_id()
        self.stats = LiveStats()
        self.interval = cfg.source.poll_interval_s or adapter.provider.default_interval_s
        self._started_ms = round(clock() * 1000)
        self._number = 0
        self._aircraft: dict[str, dict] = {}
        self._source = SourceClock(self.run_id, cfg.airport.icao, adapter.provider.name, cfg.source.stale_after_ms)
        # Nothing has been heard from the source yet.
        self.status, self._since_ms, self._detail, self._beat_at = "stale", self._started_ms, "starting", None
        self._rate_limited = self._failed = 0

    def _ms(self) -> int:
        return round(self.clock() * 1000)

    def heartbeat(self, status: str | None = None, detail: str | None = None) -> tuple[str, str]:
        now = self.clock()
        self._beat_at = now
        event = SourceStatusV1(
            run_id=self.run_id, airport=self.cfg.airport.icao, source=self.adapter.provider.name,
            status=status or self.status, sent_ms=round(now * 1000), records_sent=self.stats.records,
            at_ms=round(now * 1000) if status else self._since_ms, last_data_ms=self._source.last,
            detail=detail if status else self._detail)
        return event.airport, event.model_dump_json()

    def _changes(self, events) -> Iterator[tuple[str, str]]:
        for event in events:
            if event.status == self.status:
                continue
            self.status, self._since_ms, self._detail = event.status, event.at_ms, event.detail
            self.stats.stales += event.status == "stale"
            yield self.heartbeat()

    def _control(self, kind: str, icao: str) -> tuple[str, str]:
        self.stats.flushes += kind == "flush"
        self.stats.ends += kind == "end"
        return icao, ControlV1(control=kind, run_id=self.run_id, icao24=icao).model_dump_json()

    def _records(self, poll: Poll) -> Iterator[tuple[str, str]]:
        newer = set()
        for record in poll.records:
            icao, t, position = record["icao24"], record["t_ms"], (record["point"]["lat"], record["point"]["lon"])
            known = self._aircraft.get(icao)
            # A bad address still goes to the job (dead letter), but no control message can name it.
            if runs.ICAO24.fullmatch(icao) and (known is None or t > known["t_ms"]):
                if known and position == known["position"] and t - known["t_ms"] < 1000:
                    self.stats.near_repeats += 1
                self._aircraft[icao] = {"t_ms": t, "position": position, "changed": self.clock(), "flushed": False}
                newer.add(icao)
            self._number += 1
            line = {**record, "run_id": self.run_id, "event_id": f"l{self._started_ms:013d}{self._number:09d}"}
            self.stats.records += 1
            self.stats.age_ms.append(record["received_ms"] - t)
            yield icao, json.dumps(line, separators=(",", ":"))
        # Nothing newer arrived to push out the last points of the others.
        for icao, known in list(self._aircraft.items()):
            if icao in newer:
                continue
            if self.clock() - known["changed"] >= END_AFTER_S:
                del self._aircraft[icao]
                yield self._control("end", icao)
            elif not known["flushed"]:
                known["flushed"] = True
                yield self._control("flush", icao)

    def _wait_s(self, poll: Poll) -> float:
        """How long after this response the next request may start, beyond the usual interval."""
        if poll.detail is None:
            self._rate_limited = self._failed = 0
            return 0
        if poll.status == 429:
            self._rate_limited += 1
            asked = poll.retry_after_s
            if asked is None:
                asked = RATE_LIMIT_S[min(self._rate_limited, len(RATE_LIMIT_S)) - 1]
            return max(asked, 60, self.interval)
        self._failed += 1
        return min(BACKOFF_S * 2 ** (self._failed - 1), BACKOFF_MAX_S) * random.uniform(0.9, 1.1)

    def end_all(self) -> Iterator[tuple[str, str]]:
        for icao in list(self._aircraft):
            del self._aircraft[icao]
            yield self._control("end", icao)

    def messages(self, stop: Callable[[], bool]) -> Iterator[tuple[str, str]]:
        """(key, line) in the order they must be sent. Ends every aircraft once stop() is true."""
        yield self.heartbeat()
        previous = None
        while not stop():
            began = self.clock()
            self.stats.requests += 1
            if previous is not None:
                self.stats.interval_s.append(round(began - previous, 3))
            previous = began
            try:
                poll = self.adapter.poll()
            except SourceError as error:
                self.stats.statuses[error.status] += 1
                raise
            self.stats.statuses[poll.status or poll.detail] += 1
            self.stats.latency_ms.append(poll.latency_ms)
            self.stats.no_position += poll.no_position
            if poll.skew_ms is not None:
                self.stats.skew_ms.append(poll.skew_ms)
            yield from self._records(poll)
            if poll.detail is None:   # a valid answer, with or without aircraft
                yield from self._changes(self._source.data(self._ms()))
            next_at = max(began + self.interval, self.clock() + self._wait_s(poll))
            while not stop():
                yield from self._changes(self._source.tick(self._ms(), poll.detail))
                if self.clock() - self._beat_at >= HEARTBEAT_S:
                    yield self.heartbeat()
                left = next_at - self.clock()
                if left <= 0:
                    break
                self.sleep(min(1.0, left))
        yield from self.end_all()
        yield self.heartbeat("ended")


class Sender:
    """Kafka producer that gives up when a message is not acknowledged in time."""

    def __init__(self, bootstrap: str, topic: str):
        from confluent_kafka import Producer

        from .kafka_io import _common

        self.topic, self.failed = topic, []
        self.producer = Producer({**_common(bootstrap), "linger.ms": 50, "enable.idempotence": True,
                                  "message.timeout.ms": ACK_TIMEOUT_S * 1000})

    def _done(self, error, _message):
        if error:
            self.failed.append(error.name())

    def send(self, key: str, line: str) -> None:
        self.producer.produce(self.topic, key=key, value=line.encode("utf-8"), on_delivery=self._done)
        self.producer.poll(0)
        self._check()

    def close(self, timeout: float = ACK_TIMEOUT_S) -> None:
        if self.producer.flush(timeout):
            self.failed.append("not acknowledged")
        self._check()

    def _check(self) -> None:
        if self.failed:
            raise RuntimeError(f"Kafka did not take a message: {self.failed[0]}")


def _describe(error: BaseException) -> str:
    """Type and place only: the message of an unexpected error could quote a response."""
    if isinstance(error, SourceError):
        return f"SourceError: {error}"
    where = traceback.extract_tb(error.__traceback__)
    place = f" at {os.path.basename(where[-1].filename)}:{where[-1].lineno}" if where else ""
    return type(error).__name__ + place


def check_start(cfg: Config) -> None:
    """Everything that must hold before the first request."""
    from . import kafka_io, live_env

    if not cfg.source.kind.startswith("live-"):
        raise ConfigError("`live` needs a live-* source")
    if cfg.pseudonym_key() == DEMO_KEY:
        raise ConfigError("the public demo key must not be used on real data")
    names = [cfg.topic(name) for name in live_env.LIVE_TOPICS]
    if problems := live_env.topic_problems(kafka_io.topic_settings(cfg.kafka.bootstrap, names)):
        raise ConfigError("the live topics would keep data too long: " + "; ".join(problems))


def run_live(cfg: Config, minutes: float | None = None, *, adapter: LiveAdapter | None = None,
             sender=None, clock=time.time, sleep=time.sleep, out=None) -> int:
    """Send LiveSession.messages() to the raw topic. Returns the exit code."""
    out = out or (lambda line: print(line, flush=True))   # a container's stdout is a pipe
    check_start(cfg)
    adapter = adapter or LiveAdapter(cfg, clock=clock)
    sender = sender or Sender(cfg.kafka.bootstrap, cfg.topic("raw"))
    session = LiveSession(cfg, adapter, clock, sleep)
    asked, began = [], clock()
    for number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(number, lambda *_: asked.append(True))

    def stop():
        return bool(asked) or (minutes is not None and clock() - began >= minutes * 60)

    def report():
        s = session.stats
        out(f"requests {s.requests}, answers {dict(s.statuses)}, records sent {s.records}, "
            f"source {session.status}")

    out(f"started {session.run_id}")
    reported = began
    try:
        for key, line in session.messages(stop):
            sender.send(key, line)
            if clock() - reported >= REPORT_S:
                reported = clock()
                report()
        sender.close()
    except BaseException as error:
        out(f"live stopped: {_describe(error)}")
        try:
            if sender.failed:   # Kafka itself is the trouble: nothing more can be trusted to arrive
                raise RuntimeError
            # So that the job does not keep the points of these aircraft. Sending does not wait.
            for key, line in [*session.end_all(), session.heartbeat("ended", "error")]:
                sender.send(key, line)
            sender.close(10)
        except Exception:
            out("could not report the end to Kafka: run `deploy/live.sh down`")
        for line in session.stats.lines():
            out(line)
        return 1
    for line in session.stats.lines():
        out(line)
    return 0
