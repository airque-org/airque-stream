"""Every reason code, on invented identities."""
import json
from pathlib import Path

import pytest

from airque_stream import load_config, run_local
from airque_stream.config import DEMO_KEY
from airque_stream.rules import geofence, privacy, validate
from airque_stream.rules.normalize import pseudonym

CFG = load_config(Path(__file__).resolve().parents[2] / "configs" / "eddf-synthetic.yaml")
T0 = 1_763_208_000_000   # 2025-11-15T12:00:00Z


def record(**changes):
    data = {
        "schema_version": 1, "run_id": "r1", "event_id": "e00000001", "source": "synthetic",
        "license": "synthetic", "icao24": "00aa01", "t_ms": T0, "received_ms": T0,
        "meta": {"type_code": "A320", "db_flags": 0, "category": "A3", "callsigns": ["TST101"],
                 "registration": "ZZ-TEST"},
        "point": {"lat": 50.0333, "lon": 8.5706, "ground": True, "gs_kt": 10, "track_deg": 90, "flags": 0},
    }
    for path, value in changes.items():
        node, parts = data, path.split("__")
        for part in parts[:-1]:
            node = node[part]
        if value is KeyError:
            del node[parts[-1]]
        else:
            node[parts[-1]] = value
    return json.dumps(data)


def only_reason(line):
    result = run_local(CFG, [line])
    assert not result.states
    (reason, count), = result.dropped.items()
    assert count == 1
    return reason, bool(result.dlq)


DEAD = {
    "invalid_json": "{not json",
    "missing_field": record(t_ms=KeyError),
    "invalid_value": record(point__lat="north"),
    "out_of_range": record(point__lat=91.0),
}
DROPPED = {
    "non_icao_address": record(icao24="~00aa01"),
    "military": record(meta__db_flags=1),
    "interesting": record(meta__db_flags=2),
    "pia": record(meta__db_flags=4),
    "ladd": record(meta__db_flags=8),
    "vehicle": record(meta__category="C2", meta__type_code="GND"),
    "helicopter": record(meta__category="A7", meta__type_code="EC35"),
    "unknown_type": record(meta__type_code=None),
    "non_airline_type": record(meta__type_code="C172"),
    "no_airline_callsign": record(meta__callsigns=["XXTEST"]),
    "tisb": record(point__position_source="tisb_icao"),
    "outside_ground_fence": record(point__lat=50.10),
    "outside_air_fence": record(point__ground=False, point__alt_baro_ft=5000, point__lat=50.40),
}


@pytest.mark.parametrize("reason", DEAD)
def test_dead_letters(reason):
    assert only_reason(DEAD[reason]) == (reason, True)


@pytest.mark.parametrize("reason", DROPPED)
def test_intentional_drops(reason):
    assert only_reason(DROPPED[reason]) == (reason, False)


def test_every_reason_code_is_covered():
    assert set(DEAD) == set(validate.REASONS)
    assert set(DROPPED) == set(privacy.REASONS) | set(geofence.REASONS)


def test_state_prefix_is_military():
    assert only_reason(record(meta__callsigns=["GAF123"]))[0] == "military"


def test_nan_and_airborne_without_altitude_are_dead_letters():
    assert only_reason(record(point__gs_kt=float("nan")))[0] in validate.REASONS
    assert only_reason(record(point__ground=False))[0] == "missing_field"


def test_duplicate_is_per_run_and_aircraft():
    result = run_local(CFG, [record(), record(event_id="e00000002"), record(run_id="r2"),
                             record(icao24="00aa02"), record(t_ms=T0 + 1)])
    assert len(result.states) == 4 and result.dropped == {"duplicate": 1}
    assert [a.event_id for a in result.audit] == ["e00000002"]


def test_conversion_and_pseudonym():
    state, = run_local(CFG, [record(point__ground=False, point__alt_baro_ft=1000, point__gs_kt=100,
                                    point__vert_rate_fpm=600, point__track_deg=360, point__flags=1)]).states
    assert (state.height_source_m, state.height_source_reference) == (304.8, "pressure")
    assert state.ground_speed_mps == 51.444 and state.vertical_rate_mps == 3.048
    assert state.heading_deg_true == 0 and state.quality_flags == ["after_signal_gap"]
    assert state.provenance == "simulated" and state.surface == "air"
    text = state.model_dump_json()
    for secret in ("00aa01", "TST101", "ZZ-TEST"):
        assert secret not in text


def test_geometric_altitude():
    state, = run_local(CFG, [record(point__ground=False, point__alt_baro_ft=1000, point__flags=8)]).states
    assert (state.height_source_m, state.height_source_reference) == (304.8, "wgs84_ellipsoid")


def test_pseudonym_changes_each_local_day_and_with_the_key():
    def make(key, t):
        return pseudonym(key, CFG.airport, "00aa01", t)

    before, after = 1_763_247_599_000, 1_763_247_600_000   # 23:59:59 / 00:00:00 Europe/Berlin
    assert make(DEMO_KEY, T0) == make(DEMO_KEY, before)
    assert make(DEMO_KEY, before).rsplit("-A", 1)[1] != make(DEMO_KEY, after).rsplit("-A", 1)[1]
    assert make(DEMO_KEY, T0) != make(b"k" * 32, T0)


def test_demo_key_refuses_real_data():
    result = run_local(CFG, [record(source="adsb.lol")])
    assert not result.states and result.dropped == {"demo_key_real_data": 1}


def test_a_ground_point_needs_no_altitude():
    state, = run_local(CFG, [record(point__alt_baro_ft=None, point__geom_alt_ft=None)]).states
    assert (state.surface, state.height_source_m, state.height_source_reference) == ("ground", None, "unknown")


@pytest.mark.parametrize("callsign", ["@@@@@@@@", "00000000"])
def test_placeholder_callsigns_are_no_airline_callsign(callsign):
    assert only_reason(record(meta__callsigns=[callsign]))[0] == "no_airline_callsign"
