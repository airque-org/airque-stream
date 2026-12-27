"""`airque-stream live` for one minute with a made-up feed: nothing is asked of any real source.

Runs inside the tools container; tests/e2e/live_fake.sh starts it. Every identity is invented.
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "unit"))
from live_fixtures import aircraft, body  # noqa: E402

from airque_stream import load_config  # noqa: E402
from airque_stream.adapters.live import LiveAdapter  # noqa: E402
from airque_stream.live import run_live  # noqa: E402

began, calls = time.time(), [0]


def feed(_url, _headers, _timeout):
    calls[0] += 1
    n, now = calls[0], time.time()
    if n == 8:
        return 500, {}, b""
    if n == 16:
        raise TimeoutError
    entries = []
    for a in range(20):
        if a % 5 == 1 and 10 <= n < 20:   # out of sight for a while: flushed, then a new segment
            continue
        entry = aircraft(hex=f"00aa{a:02x}", flight=None if a == 2 and n < 6 else f"TST{100 + a}",
                         r=f"ZZ-T{a:02d}", lat=50.03 + a * 0.001, lon=round(8.53 + (now - began) * 0.0003, 6),
                         seen_pos=60.0 if a == 3 else 0.5, dbFlags=1 if a == 4 else None,
                         alt_baro="ground" if a == 0 else 3000)
        if a == 0:
            entry.update(lat=50.0333, gs=10.0)
        if a == 5 and n % 3 == 0:          # the same position again
            entry.update(seen_pos=2.5)
        entries.append(entry)
    return 200, {}, body(now, *entries)


cfg = load_config()
cfg = cfg.model_copy(update={"source": cfg.source.model_copy(update={"poll_interval_s": 2})})
sys.exit(run_live(cfg, minutes=1, adapter=LiveAdapter(cfg, feed)))
