"""Rule 4: within one run, keep the first record of one aircraft at one time."""
from __future__ import annotations

REASONS = ("duplicate",)


def state_key(record) -> tuple[str, str]:
    """The partition of the dedupe state. A second replay (new run_id) starts empty."""
    return record.run_id, record.icao24


def step(seen, record) -> bool:
    """`seen` holds the t_ms values of one state_key (a set, or a Flink MapState wrapper).

    True: first occurrence, keep it. False: duplicate.
    """
    if record.t_ms in seen:
        return False
    seen.add(record.t_ms)
    return True
