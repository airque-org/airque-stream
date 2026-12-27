"""Whether the data source is delivering. Without new data nothing else runs, so the side that owns
a clock has to say it."""
from __future__ import annotations

import json

from ..schemas import SourceStatusV1
from .validate import FUTURE_MS, _text


class SourceClock:
    """Returns an event only when the status changes."""

    def __init__(self, run_id: str, airport: str, source: str, stale_after_ms: int):
        self.names = {"run_id": run_id, "airport": airport, "source": source}
        self.stale_after_ms, self.last, self.status = stale_after_ms, None, "ok"

    def _change(self, status, at_ms, detail=None) -> SourceStatusV1:
        self.status = status
        return SourceStatusV1(**self.names, status=status, at_ms=at_ms, last_data_ms=self.last, detail=detail)

    def data(self, t_ms: int) -> list[SourceStatusV1]:
        if self.last is None:
            self.last = t_ms
            return [self._change("ok", t_ms)]
        if t_ms <= self.last:
            return []
        out = []
        if self.status == "ok" and t_ms - self.last > self.stale_after_ms:
            out.append(self._change("stale", self.last + self.stale_after_ms, "data gap"))
        self.last = t_ms
        if self.status == "stale":
            out.append(self._change("ok", t_ms))
        return out

    def tick(self, now_ms: int, detail: str | None = None) -> list[SourceStatusV1]:
        if self.status != "ok" or self.last is None or now_ms - self.last <= self.stale_after_ms:
            return []
        return [self._change("stale", self.last + self.stale_after_ms, detail)]


def replay_statuses(lines, airport: str, stale_after_ms: int, run_id: str | None = None) -> list[SourceStatusV1]:
    """Outages in the data time of a finished input: gaps longer than stale_after_ms.

    The times are sorted first, so the order in which partitions are read does not matter.
    """
    found = []
    for line in lines:
        try:
            record = json.loads(line)
            t, received = record["t_ms"], record["received_ms"]
            if type(t) is not int or type(received) is not int or not 10**12 < t <= received + FUTURE_MS:
                continue
            if "control" in record or (run_id is not None and record.get("run_id") != run_id):
                continue
            found.append((t, _text(record.get("run_id")) or "unknown", _text(record.get("source")) or "unknown"))
        except (ValueError, KeyError, TypeError, RecursionError):
            continue
    if not found:
        return []
    found.sort()
    clock = SourceClock(found[0][1], airport, found[0][2], stale_after_ms)
    return [event for t, _, _ in found for event in clock.data(t)]
