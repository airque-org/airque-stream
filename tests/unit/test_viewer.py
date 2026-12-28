"""watch() on the hand-written fake feed: no network, no notebook (skipped without matplotlib)."""
import os
from types import SimpleNamespace

import pytest

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")

from live_fixtures import CALLSIGN, HEX, REGISTRATION, Clock, Feed, aircraft  # noqa: E402

from airque_stream import viewer, watch  # noqa: E402

KEY_NAME = "AIRQUE_PSEUDONYM_KEY"


def run(*answers, minutes=1):
    clock, shown = Clock(), []
    feed = Feed(clock, *answers)

    def show(figure):
        axes, side = figure.axes
        cells = [cell.get_text().get_text() for table in side.tables for cell in table.get_celld().values()]
        shown.append((axes.get_title(), cells, [t.get_text() for t in side.texts]))

    watch("EDDF", minutes, show=show, transport=feed, clock=clock, sleep=clock.sleep)
    return feed, shown


def test_the_list_shows_the_aircraft_without_its_identity(monkeypatch, capsys):
    monkeypatch.delenv(KEY_NAME, raising=False)
    moving = [[aircraft(lon=8.50 + n * 0.002)] for n in range(20)]
    feed, shown = run(*moving)
    title, cells, _ = shown[-1]
    assert "1 aircraft" in title and "A320" in cells and "1,006 GPS" in cells
    everything = str(shown) + capsys.readouterr().out
    for identity in (HEX, CALLSIGN, REGISTRATION):
        assert identity not in everything
    assert "non-commercial" in everything
    assert KEY_NAME not in os.environ   # the key made for this call does not stay behind
    assert len(feed.calls) > 1


def test_an_empty_sky_still_draws_and_says_so(monkeypatch):
    monkeypatch.delenv(KEY_NAME, raising=False)
    _, shown = run([])
    assert len(shown) > 2 and shown[-1][2] == ["waiting for aircraft..."]
    assert any("source: ok" in title for title, _, _ in shown)


def test_a_refusal_is_explained_not_raised(monkeypatch, capsys):
    monkeypatch.delenv(KEY_NAME, raising=False)
    run((403, {}))
    assert "refused the request (http 403)" in capsys.readouterr().out


def test_other_airports_need_a_position():
    with pytest.raises(ValueError, match="not built in"):
        viewer.airport_config("EGLL")
    with pytest.raises(ValueError, match="together"):
        viewer.airport_config("EGLL", lat=51.47)
    cfg = viewer.airport_config("egll", 51.4706, -0.4619, "Europe/London", radius_km=50)
    assert (cfg.airport.icao, cfg.airport.air.radius_m, cfg.storage.parquet) == ("EGLL", 50_000, False)
    assert viewer.airport_config("eddm").airport.icao == "EDDM"


@pytest.mark.parametrize("icao", sorted(viewer.AIRPORTS))
def test_every_built_in_airport_has_a_basemap_with_its_credit(icao):
    found = viewer.load_basemap(icao)
    assert "OpenStreetMap" in found["attribution"] and found["places"]
    assert all(found["layers"][name] for name in viewer.LAYERS)
    assert viewer.load_basemap("ZZZZ") is None and viewer.load_basemap("../x") is None


def states(*points):
    """(seconds, lon, aircraft, heading) -> the StateV1 fields the drawing reads."""
    return [SimpleNamespace(t_ms=t * 1000, lon_deg=lon, lat_deg=50.03, segment_id=f"{who}-S0", aircraft_id=who,
                            surface="air", heading_deg_true=heading) for t, lon, who, heading in points]


def test_old_trail_points_and_silent_aircraft_leave():
    board = viewer.Board(viewer.AIRPORTS["EDDF"], trail_seconds=60)
    for state in states((0, 8.50, "a", 90), (0, 8.60, "b", 90), (100, 8.51, "a", 90), (150, 8.52, "a", 90)):
        board.add(state)
    assert [s.aircraft_id for s in board.latest()] == ["a"]
    assert [p.t_ms for p in board.trails["a-S0"]] == [100_000, 150_000]


def test_the_outline_turns_with_the_heading_and_close_numbers_part():
    nose = viewer.plane_marker(90).vertices[0]
    assert nose[0] == pytest.approx(1) and nose[1] == pytest.approx(0, abs=1e-9)
    board = viewer.Board(viewer.AIRPORTS["EDDF"])
    close = states((0, 8.5000, "a", None), (0, 8.5001, "b", None), (0, 8.70, "c", None))
    first, second, third = board.number_offsets(close)
    assert first != second and third == first
    assert board.heading(close[0]) == 0


def test_outside_a_notebook_it_fails_before_any_request():
    clock = Clock()
    feed = Feed(clock, [])
    with pytest.raises(RuntimeError, match="notebook"):
        watch(transport=feed, clock=clock, sleep=clock.sleep)
    assert not feed.calls
