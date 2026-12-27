"""Bad input ends in exactly one dead letter and never raises."""
import json
from pathlib import Path

import pytest

from airque_stream import load_config
from airque_stream.rules import pipeline
from airque_stream.schemas import DlqV1

CFG = load_config(Path(__file__).resolve().parents[2] / "configs" / "eddf-synthetic.yaml")
T0 = 1_763_208_000_000


def line(**changes):
    point = {"lat": 50.0333, "lon": 8.5706, "ground": True, **changes.pop("point", {})}
    return json.dumps({"schema_version": 1, "run_id": "r1", "event_id": "s00000001", "source": "synthetic",
                       "license": "synthetic", "icao24": "00aa01", "t_ms": T0, "received_ms": T0,
                       "meta": {"type_code": "A320", "callsigns": ["TST101"]}, "point": point, **changes})


@pytest.mark.parametrize("bad,reason", [
    (None, "invalid_json"),
    ("[" * 200_000, "invalid_json"),
    (line(event_id="\ud800", t_ms="soon"), "invalid_value"),
    (line(source="\ud800"), "invalid_value"),
    (line(event_id="D-ABCD"), "invalid_value"),
    (line().replace(str(T0), "9" * 5000, 1), "invalid_json"),
    (line(point={"gs_kt": 10**400}), "invalid_value"),
    (line(t_ms=T0 + 5001), "out_of_range"),
    (line(source="adsb.lol"), "demo_key_real_data"),
], ids=["empty", "nesting", "surrogate_id", "surrogate_source", "free_id", "huge_int", "huge_speed",
        "future", "real_data_demo_key"])
def test_one_dead_letter(bad, reason):
    result = pipeline.run_local(CFG, [bad])
    assert not result.states and not result.audit
    dead, = result.dlq
    assert dead.reason == reason and dead.model_dump_json()


def test_five_seconds_ahead_is_still_accepted():
    assert pipeline.run_local(CFG, [line(t_ms=T0 + 5000)]).states


def test_an_unexpected_error_becomes_a_dead_letter(monkeypatch):
    monkeypatch.setattr(pipeline.privacy, "exclusion_reason", lambda record: 1 / 0)
    out = pipeline.screen(CFG, line(), raw_ref="raw-0-7")
    assert isinstance(out, DlqV1) and (out.reason, out.raw_ref) == ("internal_error", "raw-0-7")
    assert (out.run_id, out.event_id) == ("r1", "s00000001")
    assert out.model_dump_json()
