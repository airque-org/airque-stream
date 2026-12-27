import json
from pathlib import Path

import pytest

from airque_stream import load_config
from airque_stream.config import ConfigError
from airque_stream.schemas import state_json_schema

ROOT = Path(__file__).resolve().parents[2]


def test_state_schema_file_matches_the_model():
    stored = json.loads((ROOT / "schemas" / "state.v1.schema.json").read_text(encoding="utf-8"))
    assert stored == state_json_schema()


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
