"""Pace, control messages, heartbeats, ids and the exit, with a fake clock and fake answers."""
import json
from pathlib import Path

import pytest

from airque_stream import live, load_config
from airque_stream.adapters.live import LiveAdapter, SourceError
from airque_stream.config import DEMO_KEY, ConfigError

from live_fixtures import CALLSIGN, HEX, NOW, REGISTRATION, Clock, Feed, aircraft

CFG = load_config(Path(__file__).parents[2] / "configs" / "eddf-live-adsbfi.yaml")
KEY = "k" * 32


def session(*answers, later=0.0):
    clock = Clock()
    clock.now += later
    feed = Feed(clock, *answers)
    return live.LiveSession(CFG, LiveAdapter(CFG, feed, clock), clock, clock.sleep), clock, feed


def run(running, clock, seconds):
    """(time since the start, message) of everything sent until stop() after `seconds`."""
    return [(clock() - NOW, json.loads(line))
            for _, line in running.messages(lambda: clock() - NOW >= seconds)]


def controls(sent, kind):
    return [(t, m["icao24"]) for t, m in sent if m.get("control") == kind]


def beats(sent):
    return [(t, m) for t, m in sent if m.get("control") == "status"]


def test_the_first_message_says_starting_and_the_last_says_ended():
    running, clock, _ = session([aircraft()])
    sent = run(running, clock, 12)
    first, last = sent[0][1], sent[-1][1]
    assert (first["status"], first["detail"], first["records_sent"]) == ("stale", "starting", 0)
    assert (last["status"], last["records_sent"]) == ("ended", running.stats.records)
    assert [m["status"] for _, m in beats(sent)] == ["stale", "ok", "ok", "ended"]
    assert sent[-2][1] == {"schema_version": 1, "control": "end", "run_id": running.run_id, "icao24": HEX}


def test_requests_keep_the_interval_over_a_hundred_polls():
    running, clock, feed = session([aircraft()])
    run(running, clock, 500)
    starts = [t for t, _, _ in feed.calls]
    assert len(starts) == 100 and min(b - a for a, b in zip(starts, starts[1:])) >= 5


def test_waits_after_429_without_and_with_retry_after():
    running, clock, feed = session(*[(429, {})] * 5, (429, {"Retry-After": "400"}), (429, {"Retry-After": "1"}), [])
    run(running, clock, 1500)
    starts = [t for t, _, _ in feed.calls]
    assert [round(b - a) for a, b in zip(starts, starts[1:])][:8] == [60, 120, 240, 300, 300, 400, 60, 5]
    assert running.stats.statuses[429] == 7


def test_failures_back_off_and_recovery_resets_them(monkeypatch):
    monkeypatch.setattr(live.random, "uniform", lambda *_: 1.0)
    running, clock, feed = session(*[(500, {})] * 8, [], (500, {}), [])
    run(running, clock, 960)
    starts = [t for t, _, _ in feed.calls]
    assert [round(b - a) for a, b in zip(starts, starts[1:])][:11] == [5, 10, 20, 40, 80, 160, 300, 300, 5, 5, 5]


def test_a_refusal_ends_the_session():
    running, clock, _ = session([aircraft()], (403, {}))
    with pytest.raises(SourceError):
        run(running, clock, 60)
    assert running.stats.statuses == {200: 1, 403: 1}


def test_stale_after_thirty_seconds_without_an_answer_then_ok_with_heartbeats_throughout():
    running, clock, _ = session([aircraft()], *[TimeoutError()] * 4, [aircraft()])
    sent = run(running, clock, 100)
    changes, last = [], None
    for t, beat in beats(sent):
        if beat["status"] != last:
            last = beat["status"]
            changes.append((t, last, beat["detail"]))
    assert [c[1] for c in changes] == ["stale", "ok", "stale", "ok", "ended"]
    assert 30 < changes[2][0] <= 32 and changes[2][2] == "TimeoutError"
    times = [t for t, _ in beats(sent)]
    assert max(b - a for a, b in zip(times, times[1:])) <= 11 and running.stats.stales == 1


def test_no_aircraft_is_not_an_outage():
    running, clock, _ = session([])
    assert [m["status"] for _, m in beats(run(running, clock, 65))].count("stale") == 1   # "starting"


def test_a_newer_position_needs_no_control_a_repeated_one_is_flushed_once():
    clock_answers = [[aircraft(seen_pos=s)] for s in (0.5, 0.5, 5.5, 10.5)]   # then the same moment again
    running, clock, _ = session(*clock_answers, [aircraft(seen_pos=0.5)])
    sent = run(running, clock, 30)
    # 0 s new, 5 s newer, 10 s and 15 s not newer (the same t), 20 s newer, 25 s newer.
    assert [t for t, _ in controls(sent, "flush")] == [10]


def test_a_missing_aircraft_is_flushed_once_also_when_the_poll_fails():
    running, clock, _ = session([aircraft()], TimeoutError(), TimeoutError(), [], [aircraft()], [])
    sent = run(running, clock, 45)
    assert len(controls(sent, "flush")) == 2 and controls(sent, "flush")[0][0] == 5


def test_ten_minutes_without_a_new_position_ends_the_aircraft():
    running, clock, _ = session([aircraft()], [])
    sent = run(running, clock, 700)
    assert controls(sent, "end") == [(600, HEX)] and running.stats.ends == 1


def test_two_starts_share_no_ids():
    ids = []
    for later in (0, 0.001):   # a restart is never in the same millisecond
        running, clock, _ = session([aircraft(), aircraft(hex="00aa12")], later=later)
        ids.append({m["event_id"] for _, m in run(running, clock, 20) if "event_id" in m})
        ids.append({running.run_id})
    assert not ids[0] & ids[2] and ids[1] != ids[3]
    assert all(len(i) == 23 and i[0] == "l" for i in ids[0])


def test_heartbeats_go_on_through_long_rate_limit_waits():
    running, clock, _ = session(*[(429, {})] * 5, [])
    times = [t for t, _ in beats(run(running, clock, 1100))]
    assert max(b - a for a, b in zip(times, times[1:])) <= 11 and times[-1] >= 1100


def test_ids_differ_within_a_response_and_an_aircraft_can_return_after_its_end():
    there, gone = [aircraft(), aircraft(hex="00aa12")], [aircraft(hex="00aa12")]
    running, clock, _ = session(there, *[gone] * 121, there, gone)
    sent = run(running, clock, 620)
    mine = [m for _, m in sent if m.get("icao24") == HEX]
    kinds = [m.get("control", "record") for m in mine]
    assert kinds == ["record", "flush", "end", "record", "flush", "end"]
    ids = [m["event_id"] for _, m in sent if "event_id" in m]
    assert len(set(ids)) == len(ids) and sent[1][1]["event_id"] != sent[2][1]["event_id"]


class Sender:
    def __init__(self, fail_after=None):
        self.sent, self.failed, self.fail_after, self.closed = [], [], fail_after, False

    def send(self, key, line):
        if self.fail_after is not None and len(self.sent) >= self.fail_after:
            raise RuntimeError(f"Kafka did not take {line}")
        self.sent.append(json.loads(line))

    def close(self, timeout=30):
        self.closed = True


@pytest.fixture
def broker(monkeypatch):
    settings = {"retention.ms": "600000", "segment.ms": "60000", "cleanup.policy": "delete"}
    from airque_stream import kafka_io

    monkeypatch.setattr(kafka_io, "topic_settings", lambda _, names: {name: settings for name in names})
    monkeypatch.setattr(live.signal, "signal", lambda *_: None)
    monkeypatch.setenv("AIRQUE_PSEUDONYM_KEY", KEY)
    monkeypatch.setenv("ADSBLOL_API_KEY", "lol-secret")
    return settings


def start(*answers, sender=None, minutes=1):
    clock = Clock()
    feed, sender, printed = Feed(clock, *answers), sender or Sender(), []
    code = live.run_live(CFG, minutes, adapter=LiveAdapter(CFG, feed, clock), sender=sender,
                         clock=clock, sleep=clock.sleep, out=printed.append)
    return code, sender, feed, "\n".join(printed)


def assert_no_secrets(text):
    for secret in (KEY, "lol-secret", HEX, CALLSIGN, REGISTRATION, "secret response", "50.03"):
        assert secret.lower() not in text.lower()


def test_a_normal_run_exits_zero_and_prints_counts_only(broker):
    code, sender, _, printed = start([aircraft()], (500, {}), [aircraft()], minutes=2)
    assert code == 0 and sender.closed and sender.sent[-1]["status"] == "ended"
    assert "requests" in printed
    assert_no_secrets(printed)


@pytest.mark.parametrize("answers, fail_after, said", [
    ([[aircraft()], (403, {})], None, "SourceError: http 403"),
    ([[aircraft()], ZeroDivisionError(HEX)], 3, "RuntimeError at test_live_session.py")])
def test_an_abnormal_exit_is_not_zero_and_leaks_nothing(broker, answers, fail_after, said):
    sender = Sender(fail_after)
    code, sender, _, printed = start(*answers, sender=sender)
    assert code == 1 and said in printed
    if fail_after is None:   # Kafka still works: every aircraft is ended, then the run
        assert [m.get("control") for m in sender.sent[-2:]] == ["end", "status"]
        assert (sender.sent[-1]["status"], sender.sent[-1]["detail"]) == ("ended", "error")
    else:
        assert "live.sh down" in printed
    assert_no_secrets(printed)


def test_after_a_kafka_failure_nothing_more_is_sent(broker):
    class Refusing(Sender):
        def send(self, key, line):
            if self.sent:
                self.failed.append("_MSG_TIMED_OUT")
                raise RuntimeError("Kafka did not take a message")
            super().send(key, line)

    code, sender, _, printed = start([aircraft()], sender=Refusing())
    assert code == 1 and len(sender.sent) == 1 and "live.sh down" in printed


def test_a_bad_address_is_sent_on_but_never_named_in_a_control_message(broker):
    code, sender, _, _ = start([aircraft(hex="nothex"), aircraft()], minutes=11)
    records = [m["icao24"] for m in sender.sent if "event_id" in m]
    assert code == 0 and records.count("nothex") == records.count(HEX) == len(records) / 2 > 100
    assert {(m["control"], m["icao24"]) for m in sender.sent if m.get("control") in ("end", "flush")} == {("end", HEX)}


@pytest.mark.parametrize("key, problem", [("", "set AIRQUE_PSEUDONYM_KEY"), (DEMO_KEY.decode(), "demo key"),
                                          (KEY, "too long")])
def test_nothing_is_requested_unless_the_start_checks_pass(broker, monkeypatch, key, problem):
    monkeypatch.setenv("AIRQUE_PSEUDONYM_KEY", key)
    if problem == "too long":
        broker["retention.ms"] = "-1"
    feed, sender = Feed(Clock(), [aircraft()]), Sender()
    with pytest.raises(ConfigError, match=problem):
        live.run_live(CFG, 1, adapter=LiveAdapter(CFG, feed), sender=sender)
    assert not feed.calls and not sender.sent
