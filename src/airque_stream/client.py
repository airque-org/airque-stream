"""Consume clean states from Kafka (extra: airque-stream[kafka])."""
from __future__ import annotations

import uuid
from typing import Iterator

from .schemas import StateV1


class StateConsumer:
    """Iterate over StateV1 messages, oldest retained first.

    idle_timeout: stop after this many seconds without a message (default: wait for ever).
    """

    def __init__(self, bootstrap: str, airport: str | None = None, topic_prefix: str = "adsb",
                 idle_timeout: float | None = None):
        from . import kafka_io

        self.airport, self.idle_timeout = airport, idle_timeout
        self._consumer = kafka_io.consumer(bootstrap, f"airque-stream-client-{uuid.uuid4().hex}",
                                           **{"auto.offset.reset": "earliest"})
        self._consumer.subscribe([f"{topic_prefix}.state.v1"])

    def __iter__(self) -> Iterator[StateV1]:
        idle = 0.0
        while self.idle_timeout is None or idle < self.idle_timeout:
            message = self._consumer.poll(0.5)
            if message is None:
                idle += 0.5
                continue
            if message.error():
                raise RuntimeError(message.error().str())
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
