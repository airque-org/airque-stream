"""stream_local must do exactly what run_local does, without Kafka."""
import subprocess
import sys
from pathlib import Path

import pytest

from airque_stream import load_config, run_local, stream_local
from airque_stream.adapters import synthetic
from airque_stream.adapters.live import LiveAdapter
from airque_stream.config import ConfigError, Source
from airque_stream.live import LiveSession

from live_fixtures import NOW, Clock, Feed, aircraft

CONFIGS = Path(__file__).parents[2] / "configs"
LIVE = load_config(CONFIGS / "eddf-live-adsbfi.yaml")
SYNTHETIC = load_config(CONFIGS / "eddf-synthetic.yaml")


@pytest.fixture(autouse=True)
def own_key(monkeypatch):
    monkeypatch.setenv("AIRQUE_PSEUDONYM_KEY", "k" * 32)


def feed(clock):
    return Feed(clock, [aircraft()], [aircraft(lat=50.0301), aircraft("00bb22", lat=51.0)],
                [aircraft(lat=50.0302), aircraft("~00cc33")], [aircraft(lat=50.0303, gs=None)], [])


def comparable(records):
    """Sorted, without the fields that differ between two sessions."""
    skip = {"run_id", "event_id", "received_ms", "raw", "raw_ref"}
    return sorted(str({k: v for k, v in r.model_dump().items() if k not in skip}) for r in records)


def test_same_records_as_run_local_from_the_same_answers():
    clock = Clock()
    session = LiveSession(LIVE, LiveAdapter(LIVE, feed(clock), clock), clock, clock.sleep)
    lines = [line for _, line in session.messages(lambda: clock() - NOW >= 40)]
    expected = run_local(LIVE, lines)

    clock, drops, statuses = Clock(), [], []
    states = list(stream_local(LIVE, on_drop=drops.append, on_status=statuses.append, max_seconds=40,
                               transport=feed(clock), clock=clock, sleep=clock.sleep))
    assert states and drops
    assert comparable(states) == comparable(expected.states)
    assert comparable(drops) == comparable([*expected.dlq, *expected.audit])
    assert len(states) + len(drops) == session.stats.records
    assert [s.status for s in statuses] == ["stale", *["ok"] * (len(statuses) - 2), "ended"]


def test_every_buffered_point_is_released_at_max_seconds():
    # Two answers and then nothing new: with a 10 s reorder window the points are still held.
    clock = Clock()
    states = list(stream_local(LIVE, max_seconds=6, clock=clock, sleep=clock.sleep,
                               transport=Feed(clock, [aircraft()], [aircraft(lat=50.0301)])))
    assert len(states) == 2 and clock() - NOW == 6


def test_stopping_early_stops_the_requests():
    clock = Clock()
    source = Feed(clock, *[[aircraft(lat=50.03 + i / 10_000)] for i in range(20)])
    stream = stream_local(LIVE, transport=source, clock=clock, sleep=clock.sleep)
    next(stream)
    asked = len(source.calls)
    stream.close()
    assert next(stream, None) is None and len(source.calls) == asked < 20


def test_synthetic_and_replay_match_run_local(tmp_path):
    expected = run_local(SYNTHETIC, synthetic.records(), run_id="r1")
    sample = tmp_path / "sample.jsonl"
    sample.write_text("\n".join(synthetic.records()) + "\n", encoding="utf-8")
    replay = SYNTHETIC.model_copy(update={"source": Source(kind="replay", path=str(sample))})
    for cfg in (SYNTHETIC, replay):
        drops = []
        states = list(stream_local(cfg, on_drop=drops.append))
        assert len(states) == synthetic.EXPECTED_STATES and len(states) + len(drops) == synthetic.EXPECTED_RAW
        assert comparable(states) == comparable(expected.states)


def test_refuses_to_start_without_a_path_or_a_key(monkeypatch):
    with pytest.raises(ConfigError, match="source.path"):
        next(stream_local(SYNTHETIC.model_copy(update={"source": Source(kind="replay")})))
    clock = Clock()
    source = feed(clock)
    monkeypatch.delenv("AIRQUE_PSEUDONYM_KEY")
    with pytest.raises(ConfigError, match="AIRQUE_PSEUDONYM_KEY"):
        next(stream_local(LIVE, transport=source, clock=clock, sleep=clock.sleep))
    assert source.calls == []


def test_needs_neither_kafka_nor_its_python_package():
    script = ("import sys; sys.modules['confluent_kafka'] = None\n"
              "from airque_stream import load_config, stream_local\n"
              f"print(len(list(stream_local(load_config({str(CONFIGS / 'eddf-synthetic.yaml')!r})))))")
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert done.stdout.strip() == str(synthetic.EXPECTED_STATES), done.stderr
