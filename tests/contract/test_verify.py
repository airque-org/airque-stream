"""The accounting and privacy checks, fed with in-process results instead of Kafka."""
import json
from pathlib import Path

import pytest

from airque_stream import load_config, run_local
from airque_stream.adapters import synthetic
from airque_stream.adapters.replay import stamp
from airque_stream.privacy_scan import leaks
from airque_stream.runs import end_messages
from airque_stream.verify import check, compare_runs, context

CFG = load_config(Path(__file__).resolve().parents[2] / "configs" / "eddf-synthetic.yaml")


def run_data():
    """What a replay of the synthetic sample leaves in the four topics."""
    stamped = list(stamp(synthetic.records(), "r1", clock=lambda: 4_000_000_000_000))
    values = [line for _, line, _ in stamped] + [v for _, v in end_messages("r1", [r for _, _, r in stamped])]
    raw = [(value, f"raw-0-{n}") for n, value in enumerate(values)]
    result = run_local(CFG, raw)
    return {"raw": raw, "sent": len(stamped), "state": [s.model_dump(mode="json") for s in result.states],
            "dlq": [d.model_dump(mode="json") for d in result.dlq],
            "audit": [a.model_dump(mode="json") for a in result.audit]}


def check_data(data):
    return check(CFG, data, data["sent"], "synthetic")


def test_complete_run_passes():
    report = check_data(run_data())
    assert report["failures"] == [] and not any(report["leaks"].values())
    assert report["duplicates"] == report["conflicts"] == report["in_flight"] == 0
    assert report["controls"] == synthetic.EXPECTED_CONTROLS and report["aircraft"] == 6


def test_runs_are_compared_only_with_the_same_input_and_key(monkeypatch):
    raw = [line for line, _ in run_data()["raw"]]
    stamped = list(stamp(synthetic.records(), "r2", clock=lambda: 4_000_000_000_001))
    later = [line for _, line, _ in stamped] + [v for _, v in end_messages("r2", [r for _, _, r in stamped])]
    first = context(CFG, raw)
    assert context(CFG, later) == first and context(CFG, raw[:-1]) != first
    monkeypatch.setenv("AIRQUE_PSEUDONYM_KEY", "k" * 32)
    assert context(CFG, raw) != first
    earlier = [{"context": first, "digest": "a"}]
    assert compare_runs(first, "a", earlier) is True and compare_runs(first, "b", earlier) is False
    assert compare_runs("other", "b", earlier) is None


def test_lost_record_fails():
    data = run_data()
    data["state"].pop()
    assert "raw != state + dlq + audit" in check_data(data)["failures"]


def test_changed_state_fails():
    data = run_data()
    data["state"][0]["lon_deg"] += 0.001
    assert check_data(data)["missing"] == check_data(data)["unexpected"] == 1


@pytest.mark.parametrize("secret,kind", [("00aa01", "icao24"), ("TST101", "callsign"), ("ZZ-TEST", "registration"),
                                         ("zztest", "registration"), ("fedcba", "hex6_shaped_tokens")])
def test_leaks_are_found(secret, kind):
    assert leaks([line for line, _ in run_data()["raw"]], [{"note": f"seen {secret}"}])[kind]


def test_parquet_holds_no_identity(tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    from airque_stream.sink import write_parquet

    data = run_data()
    write_parquet(data["state"], tmp_path / "s.parquet")
    rows = pq.read_table(tmp_path / "s.parquet").to_pylist()
    assert len(rows) == synthetic.EXPECTED_STATES and not any(leaks([line for line, _ in data["raw"]], rows).values())
    assert json.dumps(rows)
