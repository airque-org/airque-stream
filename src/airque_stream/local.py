"""stream_local: the rules on a live source or a file, in this process. No Kafka, no files written."""
from __future__ import annotations

import time
from typing import Iterator

from . import runs
from .adapters import synthetic
from .adapters.live import LiveAdapter
from .adapters.replay import read_lines, stamp
from .config import DEMO_KEY, Config, ConfigError
from .live import LiveSession
from .rules.pipeline import process
from .schemas import SourceStatusV1, StateV1


def stream_local(cfg: Config, *, on_status=None, on_drop=None, max_seconds: float | None = None,
                 transport=None, clock=time.time, sleep=time.sleep) -> Iterator[StateV1]:
    """Yield states as they become final. Dropped records go to on_drop, heartbeats to on_status.

    It only works while the caller takes states, so it cannot report `stale` while nobody does.
    A configuration error is raised by this call, before the first state is asked for.
    """
    key = cfg.pseudonym_key()   # fails here, before any request
    live = cfg.source.kind.startswith("live-")
    if live and key == DEMO_KEY:
        raise ConfigError("the public demo key must not be used on real data")
    if cfg.source.kind == "replay" and not cfg.source.path:
        raise ConfigError("source.path is required to read a replay file")
    adapter = LiveAdapter(cfg, transport, clock) if live else None
    return _stream(cfg, key, adapter, on_status, on_drop, max_seconds, clock, sleep)


def _stream(cfg, key, adapter, on_status, on_drop, max_seconds, clock, sleep) -> Iterator[StateV1]:
    began = clock()

    def over() -> bool:
        return max_seconds is not None and clock() - began >= max_seconds

    if adapter:
        session = LiveSession(cfg, adapter, clock, sleep)
        source = (line for _, line in session.messages(over))   # ends every aircraft when over
    else:
        lines = synthetic.records() if cfg.source.kind == "synthetic" else read_lines(cfg.source.path)
        stamped = stamp(lines, runs.new_run_id(), lambda: int(clock() * 1000))
        source = (line for _, line, _ in stamped)

    def items():
        for line in source:
            if not adapter and over():
                return
            yield line, None

    for out in process(cfg, key, items()):
        if isinstance(out, StateV1):
            yield out
        elif isinstance(out, SourceStatusV1):
            if on_status:
                on_status(out)
        elif on_drop:
            on_drop(out)
