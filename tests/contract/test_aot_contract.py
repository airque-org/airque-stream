"""The consumer's track rules (Airport Operations Twin), restated here and applied to our output.

Sources: AOT docs/v1-replay-contract.md; its checks/validate_v1_replay.py (validate_tracks) and
checks/check_replay_privacy.py (ANON_ID, HEX6). Phase spec section 7 lists them. This is not the AOT
validator: the gaps to it are in the README.
"""
import copy
import re
from math import cos, hypot, isfinite, radians

import pytest

from airque_stream import run_local
from airque_stream.adapters import synthetic

from test_verify import CFG

MAX_GAP_MS = {"ground": 15_000, "air": 20_000}
MAX_SPEED_MPS = {"ground": 120, "air": 400}
TOLERANCE_M = 25
AIR_REFERENCES = ("pressure", "wgs84_ellipsoid")


def words(value):
    if isinstance(value, dict):
        value = list(value.values())
    if isinstance(value, list):
        return [word for item in value for word in words(item)]
    return re.findall(r"[A-Za-z0-9~]+", value) if isinstance(value, str) else []


def segments(states):
    """Points per segment, kept in the order they were written out (not sorted)."""
    found = {}
    for s in states:
        found.setdefault(s["segment_id"], []).append(s)
    return found


def violations(states, airport="EDDF") -> set[str]:
    broken, seen = set(), set()

    def rule(name, holds):
        if not holds:
            broken.add(name)

    for s in states:
        rule("anonymous id", re.fullmatch(rf"{airport}-[0-9]{{8}}-A[0-9]{{3,}}", s["aircraft_id"]))
        rule("integer time", type(s["t_ms"]) is int)
        rule("no repeated time", (s["aircraft_id"], s["t_ms"]) not in seen)
        seen.add((s["aircraft_id"], s["t_ms"]))
        rule("coordinates", -90 <= s["lat_deg"] <= 90 and -180 <= s["lon_deg"] <= 180)
        heading, speed = s["heading_deg_true"], s["ground_speed_mps"]
        rule("heading", heading is None or 0 <= heading < 360)
        rule("speed", speed is None or (isfinite(speed) and speed >= 0))
        height, reference = s["height_source_m"], s["height_source_reference"]
        if s["surface"] == "ground":
            rule("ground height", height is None and reference == "unknown")
        else:
            rule("air height", height is not None and isfinite(height) and reference in AIR_REFERENCES)
        rule("no hex-shaped word", not any(re.fullmatch(r"~?[0-9a-fA-F]{6}", w) for w in words(s)))
    for points in segments(states).values():
        for a, b in zip(points, points[1:]):
            for name in ("aircraft_id", "surface", "provenance", "method_id"):
                rule(f"constant {name}", a[name] == b[name])
            dt = b["t_ms"] - a["t_ms"]
            rule("increasing time", dt > 0)
            rule("gap", dt <= MAX_GAP_MS[a["surface"]])
            # AOT's flat formula, with its fixed latitude.
            east = (b["lon_deg"] - a["lon_deg"]) * 111_320 * cos(radians(50.0333))
            north = (b["lat_deg"] - a["lat_deg"]) * 110_540
            rule("step", hypot(east, north) <= TOLERANCE_M + MAX_SPEED_MPS[a["surface"]] * dt / 1000 + 1e-6)
    return broken


@pytest.fixture(scope="module")
def output():
    return [s.model_dump(mode="json") for s in run_local(CFG, synthetic.records(), run_id="r1").states]


def pair(states, surface):
    """Two neighbouring points of one segment."""
    return next(points[:2] for points in segments(states).values()
                if len(points) > 1 and points[0]["surface"] == surface)


def test_the_synthetic_output_follows_every_rule(output):
    assert {s["surface"] for s in output} == {"ground", "air"}
    assert violations(output) == set()


@pytest.mark.parametrize("surface, change, expected", [
    ("ground", lambda a, b: b.update(aircraft_id="LH123"), "anonymous id"),
    ("ground", lambda a, b: b.update(t_ms=b["t_ms"] + 0.5), "integer time"),
    ("ground", lambda a, b: b.update(t_ms=a["t_ms"]), "no repeated time"),
    ("ground", lambda a, b: b.update(t_ms=a["t_ms"] - 1), "increasing time"),
    ("ground", lambda a, b: b.update(t_ms=a["t_ms"] + 15_001), "gap"),
    ("air", lambda a, b: b.update(t_ms=a["t_ms"] + 20_001), "gap"),
    ("ground", lambda a, b: b.update(t_ms=a["t_ms"] + 1000, lat_deg=a["lat_deg"] + 146 / 110_540,
                                     lon_deg=a["lon_deg"]), "step"),
    ("air", lambda a, b: b.update(t_ms=a["t_ms"] + 1000, lat_deg=a["lat_deg"] + 426 / 110_540,
                                  lon_deg=a["lon_deg"]), "step"),
    ("ground", lambda a, b: b.update(lat_deg=91.0), "coordinates"),
    ("ground", lambda a, b: b.update(heading_deg_true=360.0), "heading"),
    ("ground", lambda a, b: b.update(ground_speed_mps=-0.1), "speed"),
    ("ground", lambda a, b: b.update(height_source_m=0.0), "ground height"),
    ("ground", lambda a, b: b.update(height_source_reference="pressure"), "ground height"),
    ("air", lambda a, b: b.update(height_source_m=None), "air height"),
    ("air", lambda a, b: b.update(height_source_reference="unknown"), "air height"),
    ("ground", lambda a, b: b.update(aircraft_id=a["aircraft_id"] + "9"), "constant aircraft_id"),
    ("ground", lambda a, b: b.update(surface="air"), "constant surface"),
    ("ground", lambda a, b: b.update(provenance="observed"), "constant provenance"),
    ("ground", lambda a, b: b.update(method_id="other"), "constant method_id"),
    ("ground", lambda a, b: b.update(phase="00aa11"), "no hex-shaped word"),
])
def test_breaking_a_rule_is_found(output, surface, change, expected):
    states = copy.deepcopy(output)
    change(*pair(states, surface))
    assert expected in violations(states)
