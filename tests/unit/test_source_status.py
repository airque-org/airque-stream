"""Source outages."""
import json
import random
from pathlib import Path

from airque_stream import load_config, run_local
from airque_stream.adapters import synthetic
from airque_stream.rules.source_status import SourceClock, replay_statuses

CFG = load_config(Path(__file__).resolve().parents[2] / "configs" / "eddf-synthetic.yaml")


def brief(events):
    return [(e.status, e.at_ms, e.last_data_ms) for e in events]


def test_clock_reports_only_changes():
    clock = SourceClock("r1", "EDDF", "synthetic", 30_000)
    assert clock.tick(1) == [] and brief(clock.data(1_000)) == [("ok", 1_000, 1_000)]
    assert clock.data(31_000) == [] and clock.data(500) == []
    assert brief(clock.data(61_001)) == [("stale", 61_000, 31_000), ("ok", 61_001, 61_001)]
    assert clock.tick(91_001) == []
    assert brief(clock.tick(91_002, "timeout")) == [("stale", 91_001, 61_001)] and clock.tick(99_999) == []
    assert brief(clock.data(100_000)) == [("ok", 100_000, 100_000)]


def test_replay_result_does_not_depend_on_arrival_order():
    lines = list(synthetic.records())
    found = run_local(CFG, lines, run_id="r1").source_status
    assert [e.status for e in found] == ["ok", "stale", "ok"]
    random.Random(2).shuffle(lines)
    assert run_local(CFG, lines, run_id="r1").source_status == found


def test_times_from_the_future_and_control_messages_are_ignored():
    def line(t_ms, **more):
        return json.dumps({"run_id": "r1", "source": "x", "t_ms": t_ms, "received_ms": 2_000_000_000_000, **more})

    lines = [line(1_500_000_000_000), line(3_000_000_000_000), line(1_600_000_000_000, control="end"),
             line("late"), "not json", None]
    assert [e.status for e in replay_statuses(lines, "EDDF", 30_000)] == ["ok"]


def test_silence_of_exactly_the_threshold_is_not_an_outage():
    clock = SourceClock("r1", "EDDF", "synthetic", 30_000)
    clock.data(1_000)
    assert clock.tick(31_000) == [] and clock.data(31_000) == []
    assert [e.status for e in clock.data(61_001)] == ["stale", "ok"]
