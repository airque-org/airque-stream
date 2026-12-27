"""`airque-stream demo` passes on the sample as it is, and fails when a count is off."""
import subprocess
import sys
from pathlib import Path

import pytest

from airque_stream import load_config
from airque_stream.adapters import synthetic
from airque_stream.cli import main
from airque_stream.demo import demo_config

CONFIG = Path(__file__).parents[2] / "configs" / "eddf-synthetic.yaml"


def exit_code():
    with pytest.raises(SystemExit) as stop:
        main(["demo"])
    return stop.value.code


def test_the_settings_are_those_of_the_synthetic_config_file():
    assert demo_config() == load_config(CONFIG)


def test_passes_and_prints_the_accounts(capsys):
    assert exit_code() == 0
    out = capsys.readouterr().out
    assert "179 input records = 155 states + 6 dead letters + 18 audit drops" in out
    assert '"aircraft_id"' in out and "\nPASS" in out


def test_fails_when_a_record_is_missing(monkeypatch, capsys):
    lines = list(synthetic.records())[1:]
    monkeypatch.setattr(synthetic, "records", lambda: iter(lines))
    assert exit_code() == 1
    assert "\nFAIL" in capsys.readouterr().out


def test_fails_when_a_reason_differs(monkeypatch, capsys):
    """Same totals, one drop counted under another reason."""
    changed = {**synthetic.EXPECTED_REASONS, "military": 0, "pia": 2}
    monkeypatch.setattr(synthetic, "EXPECTED_REASONS", changed)
    assert exit_code() == 1
    assert "\nFAIL" in capsys.readouterr().out


def test_needs_only_the_base_packages_and_writes_nothing(tmp_path):
    code = ("import sys\n"
            "for name in ('confluent_kafka', 'pyarrow', 'httpx', 'matplotlib', 'pyflink'):\n"
            "    sys.modules[name] = None\n"
            "from airque_stream.cli import main\n"
            "main(['demo'])\n")
    done = subprocess.run([sys.executable, "-B", "-c", code], cwd=tmp_path, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert list(tmp_path.iterdir()) == []
