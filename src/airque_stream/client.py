"""Consume clean states from Kafka (extra: airque-stream[kafka])."""
from __future__ import annotations

import time
import uuid
from typing import Callable, Iterator

from .schemas import SourceStatusV1, StateV1


class StatusWatch:
    """Turns heartbeats, and their absence, into calls: one per change of run or status."""

    def __init__(self, on_status, stale_after_s: float = 30, airport: str | None = None, clock=time.time):
        self.on_status, self.stale_after_s, self.airport, self.clock = on_status, stale_after_s, airport, clock
        self._heard, self._last, self._seen = clock(), None, None

    def _report(self, event: SourceStatusV1) -> None:
        self._last = event
        if (event.run_id, event.status) != self._seen:
            self._seen = event.run_id, event.status
            self.on_status(event)

    def message(self, event: SourceStatusV1) -> None:
        if self.airport is not None and event.airport != self.airport:
            return
        # A backlog delivered after a recovery says nothing about now.
        if event.sent_ms is None or self.clock() * 1000 - event.sent_ms > self.stale_after_s * 1000:
            return
        self._heard = self.clock()
        self._report(event)

    def tick(self) -> None:
        last, now = self._last, self.clock()
        if now - self._heard <= self.stale_after_s or (last and last.status in ("stale", "ended")):
            return
        self._report(SourceStatusV1(
            run_id=last.run_id if last else "", airport=last.airport if last else self.airport or "",
            source=last.source if last else "", status="stale", at_ms=int(now * 1000),
            last_data_ms=last.last_data_ms if last else None, detail="no heartbeat"))


class StateConsumer:
    """Iterate over StateV1 messages, oldest retained first.

    Delivery is at least once: after a recovery the same state can arrive again, so drop repeats by
    (run_id, event_id).

    idle_timeout: stop after this many seconds without a message (default: wait for ever).
    on_status: also follow the status topic and call it when the run or its status changes; it is
    called while you iterate. Silence longer than stale_after_s counts as "stale".
    """

    def __init__(self, bootstrap: str, airport: str | None = None, topic_prefix: str = "adsb",
                 idle_timeout: float | None = None, on_status: Callable[[SourceStatusV1], None] | None = None,
                 stale_after_s: float = 30):
        from . import kafka_io

        if on_status is not None and airport is None:
            raise ValueError("on_status needs an airport: heartbeats of two airports cannot be followed as one")
        self.airport, self.idle_timeout = airport, idle_timeout
        self._consumer = kafka_io.consumer(bootstrap, f"airque-stream-client-{uuid.uuid4().hex}",
                                           **{"auto.offset.reset": "earliest"})
        self._watch = None if on_status is None else StatusWatch(on_status, stale_after_s, airport)
        self._status_topic = f"{topic_prefix}.status.v1"
        topics = [f"{topic_prefix}.state.v1"] + ([self._status_topic] if on_status else [])
        self._consumer.subscribe(topics)

    def __iter__(self) -> Iterator[StateV1]:
        idle = 0.0
        while self.idle_timeout is None or idle < self.idle_timeout:
            message = self._consumer.poll(0.5)
            if self._watch:
                self._watch.tick()
            if message is None:
                idle += 0.5
                continue
            if message.error():
                raise RuntimeError(message.error().str())
            if self._watch and message.topic() == self._status_topic:
                self._watch.message(SourceStatusV1.model_validate_json(message.value()))
                continue
            idle = 0.0
            state = StateV1.model_validate_json(message.value())
            if self.airport is None or state.airport == self.airport:
                yield state

    def close(self) -> None:
        self._consumer.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
