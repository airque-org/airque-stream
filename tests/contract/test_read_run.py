"""Waiting for a run's outputs, with a fake message stream and a fake clock."""
import json

import pytest

from airque_stream.rules import pipeline
from airque_stream.sink import sink, write_parquet
from airque_stream.verify import check, collect

from test_verify import CFG, run_data

NAMES = {name: name for name in ("state", "dlq", "audit")}


def messages(data):
    return [(name, "k", json.dumps(record)) for name in NAMES for record in data[name]]


def read(found, sent):
    """Run collect() over the messages, then idle; each idle poll is one fake second."""
    now = [0.0]

    def stream():
        yield from found
        while True:
            now[0] += 1
            assert now[0] < 1000, "collect() never stopped"
            yield None

    manifest = {"run_id": "r1", "sent": sent, "started": 0.0, "start": {"raw": {0: 0}}}
    return collect(stream(), NAMES, manifest, timeout=120, clock=lambda: now[0]), manifest, now[0]


def test_complete_run_stops_two_seconds_later():
    data = run_data()
    got, manifest, took = read(messages(data), len(data["raw"]))
    assert "short" not in got and took == 2 and manifest["seconds"] == 0
    assert check(CFG, {**got, "raw": data["raw"]}, len(data["raw"]), "synthetic")["failures"] == []


def test_repeated_outputs_do_not_count_towards_completion():
    data = run_data()
    found = messages(data)
    got, _, _ = read(found[:5] + found, len(data["raw"]))
    report = check(CFG, {**got, "raw": data["raw"]}, len(data["raw"]), "synthetic")
    assert "short" not in got and report["failures"] == [] and report["duplicates"] == 5


def test_repeated_event_id_times_out_into_a_failing_report():
    data = run_data()
    data["raw"].append((data["raw"][0][0], "raw-0-999"))
    sent = len(data["raw"])
    got, manifest, took = read(messages(data), sent)
    assert got["short"] == sent - 1 and took > 120 and "seconds" not in manifest
    failures = check(CFG, {**got, "raw": data["raw"]}, sent, "x")["failures"]
    assert f"timed out: only {sent - 1} / {sent} records have an output" in failures
    assert any("repeats an event_id" in f for f in failures)


def test_bad_json_without_run_id_belongs_by_offset():
    def dead(raw_ref):
        return ("dlq", None, json.dumps({"run_id": None, "event_id": None, "raw_ref": raw_ref}))

    now = {"run_id": "r1", "sent": 1, "started": 0.0, "start": {"raw": {0: 10}}}
    got = collect(iter([dead("raw-0-9"), dead("raw-0-10")]), NAMES, now, timeout=120, clock=lambda: 0.0)
    assert [r["raw_ref"] for r in got["dlq"]] == ["raw-0-10"]


def test_internal_error_fails_the_run(monkeypatch):
    monkeypatch.setattr(pipeline.privacy, "exclusion_reason", lambda record: 1 / 0)
    line = run_data()["raw"][0]
    result = pipeline.run_local(CFG, [line])
    data = {"raw": [line], "state": [], "audit": [], "dlq": [d.model_dump(mode="json") for d in result.dlq]}
    failures = check(CFG, data, 1, "x")["failures"]
    assert len(failures) == 1 and "program or setup error" in failures[0]


def test_sink_refuses_an_incomplete_run(monkeypatch):
    monkeypatch.setattr("airque_stream.runs.read", lambda *_: {"run_id": "r1", "sent": 2, "status": "sent"})
    monkeypatch.setattr("airque_stream.verify.read_run", lambda *_: {"state": [], "short": 1})
    monkeypatch.setattr("airque_stream.sink.write_parquet", lambda *_: pytest.fail("wrote Parquet"))
    with pytest.raises(TimeoutError, match="1 / 2"):
        sink(CFG)


@pytest.mark.parametrize("broken", ["conflict", "source"])
def test_parquet_is_not_written(tmp_path, broken):
    pytest.importorskip("pyarrow")
    states = run_data()["state"]
    if broken == "conflict":
        states.append({**states[0], "lon_deg": 8.0})
    else:
        states[0]["source"] = "elsewhere"
    with pytest.raises(ValueError):
        write_parquet(states, tmp_path / "s.parquet")
    assert not list(tmp_path.iterdir())


def test_later_records_and_malformed_raw_refs_are_not_counted():
    def dead(raw_ref):
        return ("dlq", None, json.dumps({"run_id": None, "event_id": None, "raw_ref": raw_ref}))

    manifest = {"run_id": "r1", "sent": 1, "started": 0.0, "start": {"raw": {0: 10}}, "end": {"raw": {0: 12}}}
    refs = ["raw-0-12", "raw-1-3", "raw", "raw-x-1", "raw-0-1-2", 7, "raw-0-11"]
    got = collect(iter([dead(r) for r in refs]), NAMES, manifest, timeout=120, clock=lambda: 0.0)
    assert [r["raw_ref"] for r in got["dlq"]] == ["raw-0-11"]
