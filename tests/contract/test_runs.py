"""Replay checks its input first and always leaves a manifest, without a broker."""
import json
import sys
import types

import pytest

from airque_stream import cli, runs
from airque_stream.adapters import synthetic
from airque_stream.config import ConfigError

from test_verify import CFG


@pytest.fixture
def broker(monkeypatch, tmp_path):
    sent = []

    def produce(_bootstrap, _topic, messages):
        batch = list(messages)
        sent.extend(batch)
        return len(batch)

    fake = types.SimpleNamespace(end_offsets=lambda *_: {0: 0}, produce=produce)
    monkeypatch.setitem(sys.modules, "airque_stream.kafka_io", fake)
    monkeypatch.setattr("airque_stream.kafka_io", fake, raising=False)
    cfg = CFG.model_copy(update={"storage": CFG.storage.model_copy(update={"path": str(tmp_path)})})
    return cfg, fake, sent


def test_demo_key_sends_nothing_from_a_mixed_file(broker):
    cfg, _, sent = broker
    real = json.dumps({"source": "adsb.lol"})
    with pytest.raises(ConfigError):
        runs.replay(cfg, [*synthetic.records(), real], "mixed")
    assert not sent


def test_manifest_is_sent_then_reading_it_again_keeps_last(broker):
    cfg, _, _ = broker
    first = runs.replay(cfg, synthetic.records(), "a")
    second = runs.replay(cfg, synthetic.records(), "b")
    assert runs.require_sent(runs.read(cfg))["sent"] == synthetic.EXPECTED_RAW
    runs.write(cfg, first)
    assert runs.read(cfg)["run_id"] == second["run_id"]


def test_failed_replay_is_recorded_and_refused(broker):
    cfg, fake, _ = broker
    fake.produce = lambda *_: 1 / 0
    with pytest.raises(ZeroDivisionError):
        runs.replay(cfg, synthetic.records(), "a")
    with pytest.raises(RuntimeError, match="failed"):
        runs.require_sent(runs.read(cfg))


def test_manifest_records_where_the_run_stops(broker):
    cfg, fake, sent = broker
    fake.end_offsets = lambda *_: {0: len(sent)}
    first = runs.replay(cfg, synthetic.records(), "a")
    runs.replay(cfg, synthetic.records(), "b")
    again = runs.read(cfg, first["run_id"])
    assert (again["start"]["raw"], again["end"]["raw"]) == ({0: 0}, {0: synthetic.EXPECTED_RAW + synthetic.EXPECTED_CONTROLS})


def test_one_end_per_aircraft_follows_the_data(broker):
    cfg, _, sent = broker
    manifest = runs.replay(cfg, synthetic.records(), "a")
    ends = sent[synthetic.EXPECTED_RAW:]
    assert (manifest["sent"], manifest["controls"]) == (synthetic.EXPECTED_RAW, synthetic.EXPECTED_CONTROLS)
    assert len({key for key, _ in ends}) == len(ends) and all(json.loads(v)["control"] == "end" for _, v in ends)
    assert [e["status"] for e in manifest["source_status"]] == ["ok", "stale", "ok"]


def test_a_failure_after_sending_is_recorded_too(broker):
    cfg, fake, sent = broker

    def end_offsets(*_):
        if sent:
            raise OSError("broker gone")
        return {0: 0}

    fake.end_offsets = end_offsets
    with pytest.raises(OSError):
        runs.replay(cfg, synthetic.records(), "a")
    assert sent and runs.read(cfg)["status"] == "failed"


def test_a_run_still_sending_is_refused():
    with pytest.raises(RuntimeError, match="sending"):
        runs.require_sent({"run_id": "r1", "status": "sending"})


def test_manifests_are_replaced_not_rewritten(broker, monkeypatch):
    cfg, _, _ = broker
    manifest = runs.replay(cfg, synthetic.records(), "a")
    monkeypatch.setattr("os.replace", lambda *_: (_ for _ in ()).throw(OSError("full disk")))
    with pytest.raises(OSError):
        runs.write(cfg, {**manifest, "status": "failed"}, latest=True)
    assert runs.read(cfg)["status"] == "sent"
    assert not list(runs._directory(cfg).glob("*.tmp"))


def test_each_write_has_its_own_temporary_file(broker, monkeypatch):
    cfg, _, _ = broker
    used, replace = [], runs.os.replace
    monkeypatch.setattr("os.replace", lambda a, b: (used.append(a.name), replace(a, b)))
    for run_id in ("r1", "r2"):
        runs.write(cfg, {"run_id": run_id}, latest=True)
    assert len(set(used)) == len(used) == 4


@pytest.mark.parametrize("args", [["--rate", "-1"], ["--load-flushes", "1"], ["--load", "--path", "x"]])
def test_replay_refuses_options_that_do_not_fit(args):
    with pytest.raises(SystemExit, match="rate|--load"):
        cli.main(["replay", *args])


def test_flush_controls_in_the_input_are_not_counted_as_records(broker):
    cfg, _, sent = broker
    manifest = runs.replay(cfg, synthetic.load(aircraft=2, flushes=2), "f")
    assert (manifest["sent"], manifest["controls"]) == (len(sent) - 6, 4 + 2)


def test_rate_limits_the_replay(broker, monkeypatch):
    cfg, _, _ = broker
    now = [0.0]
    monkeypatch.setattr(runs.time, "time", lambda: now[0])
    monkeypatch.setattr(runs.time, "sleep", lambda s: now.__setitem__(0, now[0] + s))
    runs.replay(cfg, synthetic.records(), "a", rate=100)
    assert now[0] == pytest.approx((synthetic.EXPECTED_RAW - 1) / 100)
