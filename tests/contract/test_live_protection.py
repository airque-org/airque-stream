"""Live data must not reach a file, and replays must not reach live topics with real data."""
import json
from pathlib import Path

import pytest

from airque_stream import load_config, runs
from airque_stream.config import ConfigError
from airque_stream.live_env import topic_problems
from airque_stream.sink import sink

CONFIGS = Path(__file__).resolve().parents[2] / "configs"
GOOD = {"retention.ms": "600000", "segment.ms": "60000", "cleanup.policy": "delete"}


def config(tmp_path, old, new):
    text = (CONFIGS / "eddf-live-synthetic.yaml").read_text(encoding="utf-8")
    assert old in text
    path = tmp_path / "c.yaml"
    path.write_text(text.replace(old, new), encoding="utf-8")
    return load_config(path)


@pytest.mark.parametrize("old,new", [("topic_prefix: live", "topic_prefix: adsb"), ("parquet: false", "parquet: true")])
def test_live_sources_need_live_topics_and_no_parquet(tmp_path, old, new):
    text = (CONFIGS / "eddf-live-synthetic.yaml").read_text(encoding="utf-8").replace("kind: synthetic", "kind: live-adsbfi")
    path = tmp_path / "c.yaml"
    path.write_text(text, encoding="utf-8")
    assert load_config(path).source.kind == "live-adsbfi"
    path.write_text(text.replace(old, new), encoding="utf-8")
    with pytest.raises(ValueError, match="live source"):
        load_config(path)


def test_replay_and_sink_refuse_a_live_source(tmp_path):
    cfg = config(tmp_path, "kind: synthetic", "kind: live-adsblol")
    with pytest.raises(ConfigError, match="airque-stream live"):
        runs.replay(cfg, [], "x")
    with pytest.raises(ConfigError, match="never"):
        sink(cfg)


def test_real_records_are_not_replayed_into_live_topics(monkeypatch):
    monkeypatch.setenv("AIRQUE_PSEUDONYM_KEY", "k" * 32)
    cfg = load_config(CONFIGS / "eddf-live-synthetic.yaml")
    with pytest.raises(ConfigError, match="only synthetic"):
        runs.replay(cfg, [json.dumps({"source": "adsb.lol"})], "slice")


@pytest.mark.parametrize("name,value", [("retention.ms", "600001"), ("retention.ms", "-1"), ("segment.ms", "604800000"),
                                        ("cleanup.policy", "compact"), ("cleanup.policy", None)])
def test_topic_settings_that_keep_data_too_long_are_named(name, value):
    assert topic_problems({"live.raw.v1": GOOD}) == []
    problem, = topic_problems({"live.raw.v1": {**GOOD, name: value}})
    assert problem.startswith(f"live.raw.v1: {name}=")
