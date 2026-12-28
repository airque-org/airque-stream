"""save() and forward() on the hand-written fake feed: no network."""
import csv
import json

import pytest
from live_fixtures import CALLSIGN, HEX, REGISTRATION, Clock, Feed, aircraft

from airque_stream import forward, save, show, snapshot, stream
from airque_stream.adapters.live import SourceError


def fake():
    clock = Clock()
    feed = Feed(clock, *[[aircraft(lon=8.50 + n * 0.002)] for n in range(10)])
    return feed, {"every": 30, "transport": feed, "clock": clock, "sleep": clock.sleep}


@pytest.mark.parametrize("suffix", ["csv", "jsonl"])
def test_save_writes_states_without_identity_and_the_licence(tmp_path, suffix):
    path = tmp_path / "sub" / f"states.{suffix}"
    count = save(path, minutes=2, **fake()[1])
    text = path.read_text(encoding="utf-8")
    rows = list(csv.DictReader(text.splitlines())) if suffix == "csv" else [json.loads(x) for x in text.splitlines()]
    assert count == len(rows) > 0 and rows[0]["type_code"] == "A320"
    assert "ODbL" in (path.parent / f"states.{suffix}.LICENSE.txt").read_text(encoding="utf-8")
    for identity in (HEX, CALLSIGN, REGISTRATION):
        assert identity not in text
    again = save(path, minutes=2, **fake()[1])   # appends, with one header only
    assert len(path.read_text(encoding="utf-8").splitlines()) == count + again + (suffix == "csv")


def test_forward_sends_every_state_with_its_licence():
    got = []
    counts = forward(got.append, minutes=2, **fake()[1])
    assert counts["failed"] == 0 and counts["sent"] == sum(len(m["states"]) for m in got) > 0
    assert all(m["license"] == "ODbL-1.0" and m["license_url"].endswith("/odbl/1-0/") and "adsb.lol" in m["attribution"] for m in got)


def test_a_failing_receiver_is_reported_without_its_address(capsys):
    def broken(message):
        raise ConnectionError("https://example.invalid/?token=SECRET")

    counts = forward(broken, minutes=2, **fake()[1])
    assert counts["sent"] == 0 and counts["failed"] > 0
    err = capsys.readouterr().err
    assert "ConnectionError" in err and "SECRET" not in err


def test_adsb_fi_and_bad_targets_are_refused_before_anything_happens(tmp_path):
    feed, options = fake()
    with pytest.raises(ValueError, match="stored or passed on"):
        save(tmp_path / "a.csv", source="adsb.fi", **options)
    with pytest.raises(ValueError, match="stored or passed on"):
        forward(print, source="adsb.fi", **options)
    with pytest.raises(ValueError, match=".csv or .jsonl"):
        save(tmp_path / "a.txt", **options)
    with pytest.raises(ValueError, match="http"):
        forward("example.com", **options)
    assert not feed.calls and not list(tmp_path.iterdir())


def test_show_prints_a_readable_table_of_the_chosen_columns(capsys):
    options = fake()[1]
    show(minutes=2, fields=["type", "speed"], **options)
    out = capsys.readouterr().out
    assert "1 aircraft" in out and "A320" in out and "km/h" in out and "CLASS" not in out and "ODbL" in out
    for identity in (HEX, CALLSIGN, REGISTRATION):
        assert identity not in out
    feed, options = fake()
    with pytest.raises(ValueError, match="type"):
        show(fields=["colour"], **options)
    assert not feed.calls


def test_snapshot_returns_one_readable_item_per_aircraft():
    options = fake()[1]
    options.pop("every")
    planes = snapshot("EDDF", **options)
    assert len(planes) == 1 and planes[0].type == "A320" and planes[0].height_reference == "GPS"
    assert planes[0].speed_kmh > 0 and planes[0].time.tzinfo and "lat" in planes[0]._asdict()
    for identity in (HEX, CALLSIGN, REGISTRATION):
        assert identity not in str(planes)


def test_an_empty_sky_is_an_empty_list_but_a_dead_source_is_an_error():
    clock = Clock()
    assert snapshot(transport=Feed(clock, []), clock=clock, sleep=clock.sleep) == []
    with pytest.raises(RuntimeError, match="no usable answer"):
        snapshot(transport=Feed(clock, (500, {})), clock=clock, sleep=clock.sleep)


REFUSED_CALLS = {
    "show": lambda tmp, got, options: show(minutes=2, **options),
    "snapshot": lambda tmp, got, options: snapshot(**options),
    "save": lambda tmp, got, options: save(tmp / "states.jsonl", minutes=2, **options),
    "forward": lambda tmp, got, options: forward(got.append, minutes=2, **options),
    "stream": lambda tmp, got, options: list(stream(minutes=2, **options)),
}


@pytest.mark.parametrize("name", REFUSED_CALLS)
def test_a_refusal_is_explained_once_on_stderr_and_still_raised(name, tmp_path, capsys):
    clock, got = Clock(), []
    feed = Feed(clock, [aircraft()], [aircraft(lon=8.51)], (403, {}))   # refused after some data
    with pytest.raises(SourceError, match="^http 403$"):
        REFUSED_CALLS[name](tmp_path, got, {"transport": feed, "clock": clock, "sleep": clock.sleep})
    out, err = capsys.readouterr()
    assert err.count("adsb.lol refused the request (http 403)") == 1 and "refused" not in out
    written = "".join(path.read_text(encoding="utf-8") for path in tmp_path.iterdir())
    assert "refused" not in written + str(got)
    for private in (HEX, CALLSIGN, REGISTRATION, "api.adsb.lol", "secret response text"):
        assert private not in out + err


def test_the_printed_adsb_lol_terms_link_the_licence(capsys):
    options = fake()[1]
    list(stream(minutes=2, **options))
    assert "https://opendatacommons.org/licenses/odbl/1-0/" in capsys.readouterr().err
