"""The accounting and privacy checks, fed with in-process results instead of Kafka."""
import json
from pathlib import Path

import pytest

from airque_stream import load_config, run_local
from airque_stream.adapters import synthetic
from airque_stream.adapters.replay import stamp
from airque_stream.privacy_scan import leaks
from airque_stream.verify import check, compare_runs, context

CFG = load_config(Path(__file__).resolve().parents[2] / "configs" / "eddf-synthetic.yaml")


def run_data():
    raw = [line for _, line, _ in stamp(synthetic.records(), "r1", clock=lambda: 4_000_000_000_000)]
    result = run_local(CFG, raw)
    return {"raw": raw, "state": [s.model_dump() for s in result.states],
            "dlq": [d.model_dump() for d in result.dlq], "audit": [a.model_dump() for a in result.audit]}


def test_complete_run_passes():
    data = run_data()
    report = check(CFG, data, len(data["raw"]), "synthetic")
    assert report["failures"] == [] and not any(report["leaks"].values())


def test_runs_are_compared_only_with_the_same_input_and_key(monkeypatch):
    raw = run_data()["raw"]
    later = [line for _, line, _ in stamp(synthetic.records(), "r2", clock=lambda: 4_000_000_000_001)]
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
    assert "raw != state + dlq + audit" in check(CFG, data, len(data["raw"]), "synthetic")["failures"]


def test_changed_state_fails():
    data = run_data()
    data["state"][0]["lon_deg"] += 0.001
    assert "Flink state differs from run_local state" in check(CFG, data, len(data["raw"]), "x")["failures"]


@pytest.mark.parametrize("secret,kind", [("00aa01", "icao24"), ("TST101", "callsign"), ("ZZ-TEST", "registration"),
                                         ("zztest", "registration"), ("fedcba", "hex6_shaped_tokens")])
def test_leaks_are_found(secret, kind):
    assert leaks(run_data()["raw"], [{"note": f"seen {secret}"}])[kind]


def test_parquet_holds_no_identity(tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    from airque_stream.sink import write_parquet

    data = run_data()
    write_parquet(data["state"], tmp_path / "s.parquet")
    rows = pq.read_table(tmp_path / "s.parquet").to_pylist()
    assert len(rows) == synthetic.EXPECTED_STATES and not any(leaks(data["raw"], rows).values())
    assert json.dumps(rows)
