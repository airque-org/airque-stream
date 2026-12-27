"""Inside one segment the output must satisfy the consumer's rule (Airport Operations Twin)."""
from math import cos, hypot, radians

from airque_stream import run_local
from airque_stream.accounting import segments, step_violations
from airque_stream.adapters import synthetic

from test_verify import CFG


def states():
    result = run_local(CFG, synthetic.records(), run_id="r1")
    return [s.model_dump(mode="json") for s in result.states]


def test_every_neighbouring_pair_passes_the_consumers_numbers():
    # Written out here, not taken from the configuration or from rules/track.py.
    for points in segments(states()).values():
        for a, b in zip(points, points[1:]):
            dt, ground = b["t_ms"] - a["t_ms"], a["surface"] == "ground"
            east = (b["lon_deg"] - a["lon_deg"]) * 111_320 * cos(radians(50.0333))
            distance = hypot(east, (b["lat_deg"] - a["lat_deg"]) * 110_540)
            assert a["surface"] == b["surface"]
            assert 0 < dt <= (15_000 if ground else 20_000)
            assert distance <= 25 + (120 if ground else 400) * dt / 1000


def test_the_check_in_verify_finds_a_broken_segment():
    found = states()
    assert step_violations(CFG, found) == 0
    points = max(segments(found).values(), key=len)
    points[1]["lon_deg"] += 0.1
    assert step_violations(CFG, found) == 2
