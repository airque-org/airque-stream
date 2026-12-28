import gzip
import io
import json
import tarfile
from math import asin, atan2, cos, degrees, radians, sin
from pathlib import Path

import pytest

from airque_stream import cli, load_config, run_local
from airque_stream.adapters import adsblol, synthetic
from airque_stream.adapters.replay import read_lines, stamp

CONFIGS = Path(__file__).resolve().parents[2] / "configs"


def stamped(lines, run_id="r1", received=4_000_000_000_000):
    return [line for _, line, _ in stamp(lines, run_id, clock=lambda: received)]


def test_synthetic_counts_are_fixed():
    cfg = load_config(CONFIGS / "eddf-synthetic.yaml")
    lines = stamped(synthetic.records())
    result = run_local(cfg, lines)
    assert len(lines) == synthetic.EXPECTED_RAW
    assert len(result.states) == synthetic.EXPECTED_STATES
    assert result.dropped == dict(sorted(synthetic.EXPECTED_REASONS.items()))
    assert len(result.states) + len(result.dlq) + len(result.audit) == len(lines)


def test_two_runs_differ_only_in_run_id_and_received():
    cfg = load_config(CONFIGS / "eddf-synthetic.yaml")

    def states(run_id, received):
        found = run_local(cfg, stamped(synthetic.records(), run_id, received)).states
        return [s.model_dump(exclude={"run_id", "received_ms"}) for s in found]

    assert states("r1", 4_000_000_000_000) == states("r2", 4_000_000_000_001)


def test_slice_reads_split_tar_and_attaches_whole_trace_facts(tmp_path):
    base = 1_763_208_000 - 3600
    trace = {
        "icao": "00aa09", "r": "ZZ-TEST", "t": "A320", "timestamp": base, "trace": [
            # the callsign and category appear on a point outside the window
            [10, 50.03, 8.57, "ground", 1, 0, 0, None, {"flight": "TST900 ", "category": "A3"}, "adsb_icao", None],
            [3600, 50.03, 8.57, "ground", 2, 90, 1, None, None, "adsb_icao", None],
            [3601, 52.00, 8.57, "ground", 2, 90, 0, None, None, "adsb_icao", None],
            [3602, 50.02, 8.55, 1000, 150, 250, 0, -600, None, "adsb_icao", 1200],
        ]}
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as tar:
        data = gzip.compress(json.dumps(trace).encode())
        info = tarfile.TarInfo("./traces/09/trace_full_00aa09.json")
        info.size = len(data)
        tar.addfile(info, io.BytesIO(data))
        broken = tarfile.TarInfo("./traces/0a/trace_full_00aa0a.json")
        broken.size = 9
        tar.addfile(broken, io.BytesIO(b'{"trace":'))
    blob = buffer.getvalue()
    (tmp_path / "day.tar.aa").write_bytes(blob[:700])
    (tmp_path / "day.tar.ab").write_bytes(blob[700:])
    airport = load_config(CONFIGS / "eddf.yaml").airport
    out = tmp_path / "slice.jsonl.gz"
    counts = adsblol.cut(str(tmp_path / "day.tar.*"), airport, 1_763_208_000_000, 60, out, workers=2)
    assert counts == {"traces": 2, "aircraft": 1, "records": 2, "bad_traces": 1}
    ground, air = [json.loads(line) for line in read_lines(out)]
    assert ground["meta"]["callsigns"] == ["TST900"] and ground["meta"]["category"] == "A3"
    assert ground["point"]["ground"] and ground["event_id"] == "e00000001"
    assert air["point"]["alt_baro_ft"] == 1000 and air["point"]["geom_alt_ft"] == 1200


def test_slice_fails_when_no_trace_can_be_read(tmp_path):
    with tarfile.open(tmp_path / "day.tar.aa", "w") as tar:
        for name in ("00aa0a", "00aa0b"):
            info = tarfile.TarInfo(f"./traces/0a/trace_full_{name}.json")
            info.size = 9
            tar.addfile(info, io.BytesIO(b'{"trace":'))
    with pytest.raises(SystemExit, match="none of the 2 traces"):
        cli.main(["slice", "--config", str(CONFIGS / "eddf.yaml"), "--input", str(tmp_path / "day.tar.*"),
                  "--airport", "EDDF", "--start", "2025-11-15T12:00Z", "--minutes", "60",
                  "--out", str(tmp_path / "slice.jsonl.gz"), "--workers", "2"])


def test_run_local_stamps_lines_that_have_no_run_id():
    cfg = load_config(CONFIGS / "eddf-synthetic.yaml")
    assert not run_local(cfg, synthetic.records()).states
    result = run_local(cfg, synthetic.records(), run_id="demo")
    assert len(result.states) == synthetic.EXPECTED_STATES
    assert {s.run_id for s in result.states} == {"demo"}


def test_load_sample_counts_are_fixed():
    cfg = load_config(CONFIGS / "eddf-synthetic.yaml")
    result = run_local(cfg, synthetic.load(), run_id="r1")
    expected = synthetic.EXPECTED_LOAD
    assert (len(result.states), result.dropped) == (expected["states"], expected["reasons"])
    assert len({s.segment_id for s in result.states}) == expected["shape"]["segments"]
    flushed = list(synthetic.load(flushes=2))
    assert len(flushed) == 29_530 + 400   # their effect on the output is checked in the recovery test


@pytest.mark.parametrize("air_radius_m", [30_000, 60_000, 300_000])
def test_slice_precut_holds_the_whole_air_fence(air_radius_m):
    airport = load_config(CONFIGS / "eddf.yaml").airport
    air = airport.air.model_copy(update={"radius_m": air_radius_m})
    airport = airport.model_copy(update={"air": air})
    lat, lon, dlat, dlon = adsblol.precut_box(airport)
    for bearing in range(0, 360, 5):   # points on the fence itself
        d, b, p = air_radius_m / 6_371_000, radians(bearing), radians(lat)
        p2 = asin(sin(p) * cos(d) + cos(p) * sin(d) * cos(b))
        l2 = atan2(sin(b) * sin(d) * cos(p), cos(d) - sin(p) * sin(p2))
        assert abs(degrees(p2) - lat) <= dlat and abs(degrees(l2)) <= dlon
