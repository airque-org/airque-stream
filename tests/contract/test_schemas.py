import json
from pathlib import Path

import pytest

from airque_stream import load_config
from airque_stream.config import ConfigError
from airque_stream.schemas import source_status_json_schema, state_json_schema

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("name, schema", [("state", state_json_schema),
                                          ("source_status", source_status_json_schema)])
def test_schema_files_match_the_models(name, schema):
    stored = json.loads((ROOT / "schemas" / f"{name}.v1.schema.json").read_text(encoding="utf-8"))
    assert stored == schema()


def test_real_data_needs_an_own_key(monkeypatch):
    cfg = load_config(ROOT / "configs" / "eddf.yaml")
    monkeypatch.delenv("AIRQUE_PSEUDONYM_KEY", raising=False)
    with pytest.raises(ConfigError):
        cfg.pseudonym_key()
    monkeypatch.setenv("AIRQUE_PSEUDONYM_KEY", "short")
    with pytest.raises(ConfigError):
        cfg.pseudonym_key()
    monkeypatch.setenv("AIRQUE_PSEUDONYM_KEY", "k" * 32)
    assert cfg.pseudonym_key() == b"k" * 32


@pytest.mark.parametrize("old,new", [
    ("kind: replay", "kind: live-adsblol"),
    ("kind: replay", "kind: live-adsbfi"),
    ("mode: strict", "mode: internal"),
    ("  path: ./out", "  path: ./out\nbridge: {enabled: true}"),
    ("  path: ./out", "  path: ./out\nunknown_option: 1"),
])
def test_unimplemented_options_are_errors(tmp_path, old, new):
    text = (ROOT / "configs" / "eddf.yaml").read_text(encoding="utf-8")
    assert old in text
    bad = tmp_path / "bad.yaml"
    bad.write_text(text.replace(old, new), encoding="utf-8")
    with pytest.raises(ValueError):
        load_config(bad)


def test_an_unknown_timezone_is_named(tmp_path):
    text = (ROOT / "configs" / "eddf.yaml").read_text(encoding="utf-8").replace("Europe/Berlin", "Mars/Base")
    (tmp_path / "c.yaml").write_text(text, encoding="utf-8")
    with pytest.raises(ValueError, match="Mars/Base"):
        load_config(tmp_path / "c.yaml")


def test_an_empty_kafka_section_takes_the_broker_from_the_environment(tmp_path, monkeypatch):
    text = (ROOT / "configs" / "eddf-synthetic.yaml").read_text(encoding="utf-8")
    start = text.index("kafka:")
    end = text.index("\nstorage:", start)
    (tmp_path / "c.yaml").write_text(text[:start] + "kafka:" + text[end:], encoding="utf-8")
    monkeypatch.setenv("AIRQUE_KAFKA_BOOTSTRAP", "broker:1")
    assert load_config(tmp_path / "c.yaml").kafka.bootstrap == "broker:1"
