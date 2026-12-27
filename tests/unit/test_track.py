"""Ordering, late points and segments, on invented positions."""
import json
import random
from pathlib import Path

import pytest

from airque_stream import load_config
from airque_stream.adapters import synthetic
from airque_stream.adapters.replay import stamp
from airque_stream.config import DEMO_KEY
from airque_stream.rules import track
from airque_stream.rules.pipeline import apply, partition_key
from airque_stream.schemas import RawV1

CFG = load_config(Path(__file__).resolve().parents[2] / "configs" / "eddf-synthetic.yaml")
T0 = 1_763_208_000_000   # 2025-11-15T12:00:00Z


def point(dt, ground=True, lat=50.0333, lon=8.5600, icao="00aa01", t0=T0):
    return RawV1.model_validate({
        "schema_version": 1, "run_id": "r1", "event_id": f"s{(t0 + dt) % 10**8:08d}", "source": "synthetic",
        "license": "synthetic", "icao24": icao, "t_ms": t0 + dt, "received_ms": t0 + dt,
        "meta": {"type_code": "A320", "callsigns": ["TST101"]},
        "point": {"lat": lat, "lon": lon, "ground": ground, "alt_baro_ft": None if ground else 2000}})


def run(records, state=None, flush=True):
    state = track.TrackState() if state is None else state
    out = [o for r in records for o in track.step(CFG, DEMO_KEY, state, r, r.model_dump_json())]
    return out + (track.flush(CFG, DEMO_KEY, state) if flush else [])


def flags(outputs):
    return [o.quality_flags for o in outputs]


def reasons(outputs):
    return [getattr(o, "reason", "state") for o in outputs]


def segment_count(outputs):
    return len({o.segment_id for o in outputs})


@pytest.mark.parametrize("ground,limit", [(True, 15_000), (False, 20_000)])
def test_a_gap_cuts_only_above_the_limit(ground, limit):
    assert segment_count(run([point(0, ground), point(limit, ground)])) == 1
    out = run([point(0, ground), point(limit + 1, ground)])
    assert flags(out) == [[], ["segment_gap"]] and segment_count(out) == 2


def test_disorder_of_exactly_the_limit_is_kept():
    out = run([point(0), point(20_000), point(10_000)])
    assert reasons(out) == ["state"] * 3 and [o.t_ms - T0 for o in out] == [0, 10_000, 20_000]
    out = run([point(0), point(20_000), point(9_999)])
    assert "late" in reasons(out)
    late = next(o for o in out if getattr(o, "reason", None) == "late")
    assert json.loads(late.raw)["t_ms"] == T0 + 9_999


def test_repeats_in_the_buffer_and_at_the_last_released_point():
    assert reasons(run([point(0), point(0)])) == ["duplicate", "state"]
    state = track.TrackState()
    run([point(0), point(5_000)], state)
    assert reasons(run([point(5_000)], state)) == ["duplicate"]
    assert reasons(run([point(4_000)], state)) == ["late"]   # before what was already let out


def test_surface_change_is_not_also_a_gap():
    assert flags(run([point(0), point(60_000, ground=False)])) == [[], ["segment_surface"]]


def test_a_jump_out_and_back_makes_three_segments_and_loses_nothing():
    out = run([point(0), point(2_000, lon=8.54), point(4_000)])
    assert flags(out) == [[], ["position_jump"], ["position_jump"]] and segment_count(out) == 3


def test_local_midnight_starts_a_segment_and_a_new_pseudonym():
    midnight = 1_763_247_600_000   # 00:00 Europe/Berlin
    before, after = run([point(-1_000, t0=midnight), point(0, t0=midnight)])
    assert after.quality_flags == ["segment_day"] and before.aircraft_id != after.aircraft_id
    assert after.segment_id == f"{after.aircraft_id}-S{midnight}"


def control(kind, icao="00aa01"):
    return json.dumps({"control": kind, "run_id": "r1", "icao24": icao})


def test_flush_keeps_the_segment_and_end_forgets_the_aircraft():
    tracks, out = {}, []
    for line in (point(0), control("flush"), point(2_000), control("end"), point(4_000), control("flush")):
        out += apply(CFG, DEMO_KEY, tracks, line if isinstance(line, str) else line.model_dump_json())[1]
    assert [o.segment_id.rsplit("-S", 1)[1] for o in out] == [str(T0), str(T0), str(T0 + 4_000)]


def test_flushing_twice_or_an_unknown_aircraft_does_nothing():
    tracks = {}
    apply(CFG, DEMO_KEY, tracks, point(0).model_dump_json())
    assert len(apply(CFG, DEMO_KEY, tracks, control("flush"))[1]) == 1
    before = track.dump(tracks["r1", "00aa01"])
    for line in (control("flush"), control("flush", "00aa99"), control("end", "00aa99")):
        assert apply(CFG, DEMO_KEY, tracks, line)[1] == []
    assert list(tracks) == [("r1", "00aa01")] and track.dump(tracks["r1", "00aa01"]) == before


def test_a_malformed_control_message_is_a_dead_letter():
    record, outputs = apply(CFG, DEMO_KEY, {}, control("stop"))
    assert [o.reason for o in outputs] == ["invalid_value"] and outputs == [record]


def test_shuffling_by_up_to_five_seconds_changes_nothing():
    rng = random.Random(1)
    for _ in range(200):
        records = [point(i * 2_000, lon=8.56 + i * 0.0002) for i in range(12)]
        shuffled = sorted(records, key=lambda r: r.t_ms + rng.uniform(0, 5_000))
        assert [o.model_dump() for o in run(shuffled)] == [o.model_dump() for o in run(records)]


def test_state_survives_dump_and_load_at_any_position():
    lines = [line for _, line, _ in stamp(synthetic.records(), "r1", clock=lambda: 4_000_000_000_000)]

    def replay(cut):
        tracks, out = {}, []
        for position, line in enumerate(lines):
            if position == cut:
                tracks = {k: track.load(track.dump(v)) for k, v in tracks.items()}
            out += [o.model_dump_json() for o in apply(CFG, DEMO_KEY, tracks, line)[1]]
        for state in tracks.values():
            out += [o.model_dump_json() for o in track.flush(CFG, DEMO_KEY, state)]
        return out

    whole = replay(None)
    assert all(replay(cut) == whole for cut in range(len(lines)))


def test_interleaving_two_aircraft_does_not_matter():
    one = [point(i * 2_000) for i in range(10)]
    two = [point(i * 2_000, icao="00aa02", lat=50.04) for i in range(10)]

    def per_aircraft(records):
        tracks, out = {}, []
        for r in records:
            out += apply(CFG, DEMO_KEY, tracks, r.model_dump_json())[1]
        for state in tracks.values():
            out += track.flush(CFG, DEMO_KEY, state)
        return {a: [o.model_dump() for o in out if o.aircraft_id == a] for a in {o.aircraft_id for o in out}}

    mixed = [r for pair in zip(one, two) for r in pair]
    assert per_aircraft(mixed) == per_aircraft(one + two) == per_aircraft(two + one)


@pytest.mark.parametrize("metres,expected", [(265.0, []), (265.001, ["position_jump"])])
def test_a_step_of_exactly_the_allowance_is_not_a_jump(monkeypatch, metres, expected):
    monkeypatch.setattr(track, "DISTANCE_MARGIN", 1)
    monkeypatch.setattr(track, "great_circle_m", lambda *_: metres)   # allowed: 25 m + 120 m/s * 2 s
    assert flags(run([point(0), point(2_000)])) == [[], expected]


def test_partition_keys_spread_records_that_hold_no_state():
    record = point(0)
    assert partition_key(record, "00aa01", "raw-0-1") == "r1|00aa01"
    record, _ = apply(CFG, DEMO_KEY, {}, "not json")
    assert partition_key(record, None, "raw-0-1") == "raw-0-1" and partition_key(record, "00aa02", "raw-0-2") == "00aa02"
