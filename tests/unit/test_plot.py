"""scripts/plot_tracks.py draws the synthetic sample (skipped without matplotlib)."""
import runpy
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parents[2] / "scripts" / "plot_tracks.py"


def test_the_synthetic_sample_becomes_a_png(tmp_path):
    pytest.importorskip("matplotlib")
    out = tmp_path / "tracks.png"
    runpy.run_path(str(SCRIPT))["main"](["--out", str(out)])
    assert out.read_bytes().startswith(b"\x89PNG")
