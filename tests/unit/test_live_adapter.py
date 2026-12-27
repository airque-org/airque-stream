"""One response becomes raw records, or a kind of failure. No request leaves this machine."""
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from airque_stream import load_config
from airque_stream.adapters.live import MAX_BODY, BodyTooLarge, LiveAdapter, SourceError, http_get, radius_nm
from airque_stream.config import Config
from airque_stream.rules.pipeline import screen
from airque_stream.schemas import AuditV1, DlqV1, RawV1

from live_fixtures import CALLSIGN, HEX, NOW, Clock, Feed, aircraft

CONFIGS = Path(__file__).parents[2] / "configs"
CFG = load_config(CONFIGS / "eddf-live-adsbfi.yaml")
LOL = load_config(CONFIGS / "eddf-live-adsblol.yaml")


def poll(*answers, cfg=CFG, skew_s=0.0):
    clock = Clock()
    feed = Feed(clock, *answers, skew_s=skew_s)
    return LiveAdapter(cfg, feed, clock).poll(), feed


def screened(record):
    return screen(CFG, json.dumps({**record, "run_id": "r1", "event_id": "l" + "0" * 22}))


def test_fields_of_an_airborne_and_a_ground_aircraft():
    result, feed = poll([aircraft(hex="00AA11"), aircraft(hex="00aa12", alt_baro="ground", baro_rate=None,
                                                          geom_rate=64)])
    air, ground = result.records
    assert (air["icao24"], air["source"], air["license"]) == (HEX, "adsb.fi", "adsb.fi-personal-noncommercial")
    assert (air["t_ms"], air["now_ms"], air["received_ms"]) == (NOW * 1000 - 500, NOW * 1000, NOW * 1000)
    point = air["point"]
    assert (point["ground"], point["alt_baro_ft"], point["geom_alt_ft"], point["track_deg"]) == (False, 3000, 3300, 249.0)
    assert (point["vert_rate_fpm"], point["position_age_ms"], point["position_source"]) == (-700, 500, "adsb_icao")
    assert air["meta"]["callsigns"] == [CALLSIGN]
    point = ground["point"]
    assert (point["ground"], point["alt_baro_ft"], point["track_deg"], point["vert_rate_fpm"]) == (True, None, 200.0, 64)
    assert isinstance(screened(air), RawV1) and isinstance(screened(ground), RawV1)
    assert feed.calls[0][1] == "https://opendata.adsb.fi/api/v3/lat/50.027615/lon/8.545555/dist/17"
    assert radius_nm(CFG.airport) == 17


def test_facts_are_collected_over_responses_and_forgotten_after_a_day():
    clock = Clock()
    feed = Feed(clock, [aircraft(flight=None, t=None, r=None)], [aircraft(dbFlags=1)], [aircraft(flight=None, t=None)])
    adapter = LiveAdapter(CFG, feed, clock)
    first, second, third = (adapter.poll().records[0] for _ in range(3))
    assert screened(first).reason == "unknown_type" and first["meta"]["callsigns"] == []
    assert third["meta"] == second["meta"] and third["meta"]["type_code"] == "A320"
    assert screened(third).reason == "military"
    clock.sleep(24 * 3600 + 1)
    feed.answers = [[aircraft(flight=None)]]
    later = adapter.poll().records[0]
    assert (later["meta"]["callsigns"], later["meta"]["db_flags"]) == ([], 0)


def test_a_tilde_address_is_kept_for_the_privacy_rule():
    result, _ = poll([aircraft(hex="~00bb01")])
    assert screened(result.records[0]).reason == "non_icao_address"


def test_aircraft_without_a_position_are_only_counted():
    result, _ = poll([aircraft(lat=None), aircraft(seen_pos=None), {"flight": "x"}, 7, aircraft()])
    assert (len(result.records), result.no_position) == (1, 4)


@pytest.mark.parametrize("ground, age_s, dropped", [(False, 20, False), (False, 20.5, True),
                                                    (True, 15, False), (True, 15.5, True)])
def test_old_positions_are_audited(ground, age_s, dropped):
    result, _ = poll([aircraft(seen_pos=age_s, alt_baro="ground" if ground else 3000)])
    out = screened(result.records[0])
    assert (isinstance(out, AuditV1) and out.reason == "stale_position") is dropped


def test_a_source_clock_ten_seconds_ahead_keeps_the_new_point():
    result, _ = poll([aircraft(seen_pos=0)], skew_s=10)
    assert result.skew_ms == 10_000 and isinstance(screened(result.records[0]), RawV1)
    without = {**result.records[0], "now_ms": None}   # a replayed record keeps the old check
    assert isinstance(screened(without), DlqV1) and screened(without).reason == "out_of_range"


@pytest.mark.parametrize("skew_s", [30, -30])
def test_a_source_clock_exactly_at_the_limit_is_accepted(skew_s):
    result, _ = poll([aircraft()], skew_s=skew_s)
    assert result.detail is None and len(result.records) == 1


@pytest.mark.parametrize("cfg, seconds", [(CFG, 2), (LOL, 10)])
def test_an_interval_at_the_sources_limit_is_accepted(cfg, seconds):
    data = cfg.model_dump()
    data["source"]["poll_interval_s"] = seconds
    assert Config.model_validate(data).source.poll_interval_s == seconds


@pytest.mark.parametrize("skew_s", [31, -31])
def test_a_source_clock_too_far_off_voids_the_response(skew_s):
    result, _ = poll([aircraft()], skew_s=skew_s)
    assert (result.records, result.detail, result.status) == ([], "source clock off", 200)


@pytest.mark.parametrize("answer, detail", [
    (b"<html>", "bad response"), (b'{"now": 1800000000000}', "bad response"),
    (b'{"ac": [], "now": "x"}', "bad response"), (b'{"ac": [], "now": 1800000000}', "unexpected now"),
    ((500, {}), "http 500"), (TimeoutError("https://example/secret"), "TimeoutError")])
def test_failures_name_their_kind_only(answer, detail):
    result, _ = poll(answer)
    assert (result.records, result.detail) == ([], detail)


@pytest.mark.parametrize("headers, wait", [({"Retry-After": "90"}, 90), ({"retry-after": "soon"}, None), ({}, None)])
def test_rate_limit_answers(headers, wait):
    result, _ = poll((429, headers))
    assert (result.status, result.retry_after_s) == (429, wait)


@pytest.mark.parametrize("status", [301, 302, 400, 401, 403, 404])
def test_refusals_and_redirects_stop(status):
    with pytest.raises(SourceError, match=f"^http {status}$"):
        poll((status, {"Location": "https://elsewhere"}))


def test_headers_carry_no_person_and_the_key_only_to_its_source(monkeypatch):
    monkeypatch.setenv("ADSBLOL_API_KEY", "k-secret")
    _, fi = poll([])
    _, lol = poll([], cfg=LOL)
    assert set(fi.calls[0][2]) == {"User-Agent"} and lol.calls[0][2]["x-api-key"] == "k-secret"
    assert fi.calls[0][2]["User-Agent"].startswith("airque-stream/") and " " not in fi.calls[0][2]["User-Agent"]


@pytest.mark.parametrize("cfg, seconds", [(CFG, 1.9), (LOL, 9)])
def test_an_interval_below_the_sources_limit_is_refused(cfg, seconds):
    data = cfg.model_dump()
    data["source"]["poll_interval_s"] = seconds
    with pytest.raises(ValueError, match="at least"):
        Config.model_validate(data)


def serve(status, length):
    """(what http_get returns, the paths asked) from a server on this machine."""
    pytest.importorskip("httpx")
    asked = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            asked.append(self.path)
            self.send_response(status)
            self.send_header("Location", "/elsewhere")
            self.send_header("Content-Length", str(length))
            self.end_headers()
            try:
                self.wfile.write(b"x" * length)
            except OSError:   # the reader has had enough
                pass

        def log_message(self, *_):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        return http_get(f"http://127.0.0.1:{server.server_port}/", {}), asked
    finally:
        server.shutdown()


def test_the_real_transport_does_not_follow_redirects_or_read_refused_bodies():
    (status, _, content), asked = serve(302, 100)
    assert (status, content, asked) == (302, b"", ["/"])


def test_a_body_above_the_limit_is_a_failure():
    (status, _, content), _ = serve(200, MAX_BODY)
    assert (status, len(content)) == (200, MAX_BODY)
    with pytest.raises(BodyTooLarge):
        serve(200, MAX_BODY + 1)
    result, _ = poll(BodyTooLarge())
    assert (result.records, result.status, result.detail) == ([], None, "BodyTooLarge")


def test_an_empty_key_is_the_same_as_none(monkeypatch):
    # The compose file passes "" into the container when the host has no key.
    monkeypatch.setenv("ADSBLOL_API_KEY", "")
    _, lol = poll([], cfg=LOL)
    assert set(lol.calls[0][2]) == {"User-Agent"}
