"""Heartbeats on the consumer side, and their passage through the pipeline."""
import json

import pytest

from airque_stream import StateConsumer
from airque_stream.accounting import Ledger
from airque_stream.client import StatusWatch
from airque_stream.rules.pipeline import apply, partition_key, run_local
from airque_stream.schemas import SourceStatusV1

from test_track import CFG, DEMO_KEY

NOW = 1_800_000_000.0


def beat(run_id="r1", status="ok", age_s=0.0, at=NOW):
    return SourceStatusV1(run_id=run_id, airport="EDDF", source="synthetic", status=status, at_ms=int(at * 1000),
                          last_data_ms=None, sent_ms=int((at - age_s) * 1000), records_sent=0)


def watch():
    now, seen = [NOW], []
    return StatusWatch(seen.append, 30, clock=lambda: now[0]), now, seen


def test_silence_becomes_a_local_stale_once():
    status, now, seen = watch()
    status.message(beat())
    for seconds in (30, 31, 90):
        now[0] = NOW + seconds
        status.tick()
    assert [(e.status, e.detail) for e in seen] == [("ok", None), ("stale", "no heartbeat")]


def test_no_stale_after_the_run_ended():
    status, now, seen = watch()
    status.message(beat(status="ended"))
    now[0] = NOW + 90
    status.tick()
    assert [e.status for e in seen] == ["ended"]


def test_old_heartbeats_do_not_count():
    status, now, seen = watch()
    status.message(beat(age_s=31))
    now[0] = NOW + 31
    status.message(beat(age_s=40, at=NOW + 31))
    status.tick()
    assert [e.detail for e in seen] == ["no heartbeat"]


def test_a_new_run_is_reported():
    status, _, seen = watch()
    for event in (beat(), beat(), beat(run_id="r2")):
        status.message(event)
    assert [e.run_id for e in seen] == ["r1", "r2"]


def test_on_status_needs_an_airport():
    pytest.importorskip("confluent_kafka")
    with pytest.raises(ValueError, match="airport"):
        StateConsumer("localhost:1", on_status=print)


def test_status_messages_are_passed_on_and_not_counted():
    line = beat().model_dump_json()
    record, outputs = apply(CFG, DEMO_KEY, {}, line)
    assert record == beat() and outputs == [] and partition_key(record, "EDDF", "raw-0-0") == "status"
    assert run_local(CFG, [line]).dlq == []
    ledger = Ledger(CFG, DEMO_KEY)
    ledger.raw(line, "raw-0-0")
    assert (ledger.report()["raw"], ledger.report()["controls"]) == (0, 0)
    assert apply(CFG, DEMO_KEY, {}, json.dumps({"control": "status"}))[1][0].reason == "invalid_value"
