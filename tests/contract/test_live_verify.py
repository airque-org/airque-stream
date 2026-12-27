"""live-verify passes a complete run and fails each way a run can be wrong. No broker, no network."""
import json
from pathlib import Path

import pytest

from airque_stream import live_verify, load_config
from airque_stream.accounting import TOPIC_OF
from airque_stream.adapters.live import LiveAdapter
from airque_stream.live import LiveSession
from airque_stream.live_verify import LiveVerifier, follow
from airque_stream.rules.pipeline import apply
from airque_stream.schemas import ControlV1, SourceStatusV1

from live_fixtures import NOW, Clock, Feed, aircraft

CFG = load_config(Path(__file__).parents[2] / "configs" / "eddf-live-adsbfi.yaml")
KEY = b"k" * 32


def a_run():
    """The messages of a short live run and of the job behind it, in the order they are read."""
    clock = Clock()
    answers = [[aircraft(), aircraft(hex="00aa12", flight="TST102", r="ZZ-TWO")]] * 3 + [[aircraft()]]
    session = LiveSession(CFG, LiveAdapter(CFG, Feed(clock, *answers), clock), clock, clock.sleep)
    messages, tracks = [], {}
    for offset, (key, line) in enumerate(session.messages(lambda: clock() - NOW >= 30)):
        messages.append(("raw", 0, offset, key, line))
        record, outputs = apply(CFG, KEY, tracks, line, f"raw-0-{offset}")
        if isinstance(record, SourceStatusV1):
            messages.append(("status", 0, offset, key, line))
        elif not isinstance(record, ControlV1) or outputs:
            # The keys the job writes: state by pseudonym, the others by ids that are never public.
            messages += [(TOPIC_OF[type(o)], 0, offset, getattr(o, "aircraft_id", key), o.model_dump_json())
                         for o in outputs]
    return messages


def check(messages, minutes=None, then=()):
    clock = Clock()

    def stream():
        yield from messages
        yield from then
        while True:   # nothing more arrives, and time passes
            clock.sleep(1)
            yield None

    verifier, printed = LiveVerifier(CFG, KEY, clock), []
    return follow(verifier, stream(), minutes, printed.append), verifier


def outputs_of(messages, name):
    return [i for i, m in enumerate(messages) if m[0] == name]


def changed(message, **fields):
    return (*message[:4], json.dumps({**json.loads(message[4]), **fields}))


def test_a_complete_run_passes_also_with_repeated_outputs_and_outputs_first():
    messages = a_run()
    states = [messages[i] for i in outputs_of(messages, "state")]
    problem, verifier = check([states[0], *messages, *states])
    report = verifier.ledger.report()
    assert problem is None and states and report["duplicates"] == len(states) + 1
    assert report["raw"] == report["state"] + report["dlq"] + report["audit"] and not any(verifier.leaks().values())


def test_a_missing_output_fails():
    messages = a_run()
    del messages[outputs_of(messages, "state")[1]]
    assert "missing" in check(messages)[0]


def test_an_extra_output_fails():
    messages = a_run()
    extra = changed(messages[outputs_of(messages, "state")[0]], event_id="l" + "9" * 22, segment_id="other")
    assert check([*messages, extra])[0] == "an output without an input"


def test_a_different_output_fails():
    messages = a_run()
    i = outputs_of(messages, "state")[0]
    messages[i] = changed(messages[i], lon_deg=8.0)
    assert check(messages)[0] == "an output differs from what the rules give"


def test_waiting_too_long_fails():
    messages = [m for m in a_run() if m[0] in ("raw", "status")]
    assert "missing" in check([m for m in messages if '"ended"' not in m[4]])[0]
    assert check([m for m in messages[:2]])[0] == "no heartbeat for 60 s: `live` is gone"
    assert check(a_run()[:-4], minutes=0.5)[0].startswith("not complete")


def test_a_run_without_data_or_without_its_start_fails():
    assert check([])[0] == "no heartbeat of a `live` run"
    assert check(a_run()[4:])[0].startswith("`live` had already started")
    ends = [m for m in a_run() if m[0] == "raw" and '"control":"status"' in m[4]]
    quiet = [changed(ends[0]), changed(ends[-1], records_sent=0)]
    assert check([quiet[0], quiet[1], ("status", *quiet[1][1:])])[0] == "the run has no records"


def test_ended_with_an_error_or_a_leak_fails():
    messages = a_run()
    last = outputs_of(messages, "raw")[-1]
    failed = list(messages)
    failed[last] = changed(failed[last], detail="error")
    assert check(failed)[0] == "`live` stopped with an error"


@pytest.mark.parametrize("which", [0, -1], ids=["public before the raw record", "raw record first"])
def test_an_identity_in_public_output_fails_at_once_in_either_order(which):
    messages = a_run()[:-3]   # no "ended": the leak alone must fail
    i = outputs_of(messages, "status")[which]
    messages[i] = changed(messages[i], detail="seen TST101")
    problem, verifier = check(messages)
    assert problem == "real identity found in the public output" and verifier.leaks()["callsign"] == 1


@pytest.mark.parametrize("broken", [("state", 0, 0, "k", "not json"), RuntimeError("secret 00aa11"),
                                    KeyboardInterrupt()])
def test_an_error_of_its_own_fails_and_quotes_nothing(monkeypatch, broken):
    from airque_stream import kafka_io

    def stream(*_):
        if isinstance(broken, BaseException):
            raise broken
        yield broken

    monkeypatch.setattr(kafka_io, "follow_end", stream)
    monkeypatch.setenv("AIRQUE_PSEUDONYM_KEY", KEY.decode())
    printed = []
    assert live_verify.live_verify(CFG, out=printed.append) == 1
    assert printed[-1].startswith("FAIL: live-verify error") and "00aa11" not in "".join(printed)


def test_every_progress_line_adds_up():
    messages = a_run()
    for order in (messages, [m for m in messages if m[0] != "raw"] + [m for m in messages if m[0] == "raw"]):
        verifier, waited, early = LiveVerifier(CFG, KEY), 0, 0
        for message in order:
            verifier.feed(*message)
            total, parts = verifier.lines()[0].split(" : ")[1].split(" = ")
            *plus, minus = [int(n) for n in parts.replace("- ", "+ ").split(" + ")]
            assert int(total) == sum(plus) - minus
            waited, early = max(waited, plus[-1]), max(early, minus)
        assert waited if order is messages else early
