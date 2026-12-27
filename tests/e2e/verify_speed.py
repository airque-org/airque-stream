"""Does live-verify stay as fast over a long run? Made-up messages, a fake clock, no broker.

usage: python tests/e2e/verify_speed.py [hours] [aircraft]     (two polls a round of 5 s)
"""
import json
import sys
import time
from pathlib import Path

from airque_stream import load_config
from airque_stream.accounting import TOPIC_OF
from airque_stream.live_verify import LiveVerifier
from airque_stream.rules.pipeline import apply

hours, fleet = float(sys.argv[1]) if len(sys.argv) > 1 else 2, int(sys.argv[2]) if len(sys.argv) > 2 else 60
cfg = load_config(Path(__file__).parents[2] / "configs" / "eddf-live-adsbfi.yaml")
key, now, tracks = b"k" * 32, [1_800_000_000.0], {}
verifier = LiveVerifier(cfg, key, lambda: now[0])
rounds, offset, spent, fed = int(hours * 720), 0, [0.0, 0.0], [0, 0]
for n in range(rounds):
    now[0] += 5
    t_ms, messages = int(now[0] * 1000), []
    for a in range(fleet):
        icao = f"{0x100000 + a + fleet * (n // 240):06x}"   # other aircraft every 20 minutes
        offset += 1
        line = json.dumps({"schema_version": 1, "run_id": "r", "event_id": f"l{offset:022d}", "source": "adsb.fi",
                           "license": "x", "icao24": icao, "t_ms": t_ms, "received_ms": t_ms,
                           "meta": {"type_code": "A320", "callsigns": [f"T{icao[1:].upper()}"]},
                           "point": {"lat": 50.0 + a * 1e-4, "lon": 8.5 + (n % 240) * 1e-4, "ground": False,
                                     "alt_baro_ft": 3000}})
        messages.append(("raw", 0, offset, icao, line))
        messages += [(TOPIC_OF[type(o)], 0, offset, getattr(o, "aircraft_id", icao), o.model_dump_json())
                     for o in apply(cfg, key, tracks, line, f"raw-0-{offset}")[1]]
    half = n * 2 // rounds
    began = time.perf_counter()
    for message in messages:
        verifier.feed(*message)
        verifier.failure()
    spent[half] += time.perf_counter() - began
    fed[half] += len(messages)
    if n + 1 in (rounds // 2, rounds):
        rss = next(row for row in Path("/proc/self/status").read_text().splitlines() if row.startswith("VmRSS"))
        print(f"half {half + 1}: {fed[half]} messages, {spent[half] / fed[half] * 1e6:.1f} us each, {rss.split()[1]} kB")
print(f"{hours:g} h, {fleet} aircraft a poll; last failure check: {verifier.failure()}")
