"""One replay = one run. The manifest in <storage>/runs/ says where its messages start."""
from __future__ import annotations

import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .adapters.replay import stamp
from .config import DEMO_KEY, Config, ConfigError
from .rules.source_status import replay_statuses
from .schemas import ControlV1

TOPICS = ("raw", "state", "dlq", "audit")
ICAO24 = re.compile(r"~?[0-9a-f]{6}")


def new_run_id() -> str:
    return f"run-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:12]}"


def end_messages(run_id: str, records) -> list[tuple[str, str]]:
    """(key, value) of one "end" per aircraft in the records: nothing else pushes out its last points."""
    aircraft = {r.get("icao24") for r in records if r is not None}
    return [(icao, ControlV1(control="end", run_id=run_id, icao24=icao).model_dump_json())
            for icao in sorted(a for a in aircraft if isinstance(a, str) and ICAO24.fullmatch(a))]


def replay(cfg: Config, lines, label: str, rate: float = 0) -> dict:
    """Send one input to the raw topic and keep the run manifest: sending, then sent or failed."""
    from . import kafka_io

    if cfg.source.kind.startswith("live-"):
        raise ConfigError("replay does not send to a live source: use `airque-stream live`")
    demo = cfg.pseudonym_key() == DEMO_KEY
    lines = list(lines)
    # Check everything before the first message leaves: a mixed file must not be half sent.
    if any(r is not None and "control" not in r and r.get("source") != "synthetic"
           for _, _, r in stamp(lines, "check")):
        if demo:
            raise ConfigError("the public demo key must not be used on real data")
        if cfg.kafka.topic_prefix.startswith("live"):
            raise ConfigError("only synthetic records may be replayed into live topics")
    run_id, broker = new_run_id(), cfg.kafka.bootstrap
    start = {name: kafka_io.end_offsets(broker, cfg.topic(name)) for name in TOPICS}

    records, sent_lines, ends = [], [], []

    def messages():
        previous, started = None, time.time()
        for key, line, record in stamp(lines, run_id):
            if rate:   # at most `rate` messages a second
                time.sleep(max(0.0, started + len(sent_lines) / rate - time.time()))
            t_ms = record.get("t_ms") if record else None
            if cfg.source.speed and isinstance(t_ms, int):
                if previous is not None and t_ms > previous:
                    time.sleep((t_ms - previous) / 1000 / cfg.source.speed)
                previous = max(previous or t_ms, t_ms)
            records.append(record)
            sent_lines.append(line)
            yield key, line
        ends.extend(end_messages(run_id, records))   # same key as the data, so after it
        yield from ends

    manifest = {"run_id": run_id, "input": label, "status": "sending", "started": time.time(), "start": start}
    write(cfg, manifest, latest=True)
    try:
        produced = kafka_io.produce(broker, cfg.topic("raw"), messages())
        outages = replay_statuses(sent_lines, cfg.airport.icao, cfg.source.stale_after_ms)
        # end: where this run stops, so that checking it later does not read the records of later runs.
        controls = len(ends) + sum(r is not None and r.get("control") in ("end", "flush") for r in records)
        manifest.update(status="sent", sent=produced - controls, controls=controls,
                        source_status=[event.model_dump() for event in outages],
                        end={"raw": kafka_io.end_offsets(broker, cfg.topic("raw"))})
        write(cfg, manifest, latest=True)
    except BaseException:   # also Ctrl-C: the messages already sent must stay attributed
        write(cfg, {**manifest, "status": "failed"}, latest=True)
        raise
    return manifest


def require_sent(manifest: dict) -> dict:
    if manifest.get("status") != "sent":
        raise RuntimeError(f"run {manifest['run_id']} is {manifest.get('status', 'of an older version')}, "
                           "not 'sent': replay it again")
    return manifest


def _directory(cfg: Config) -> Path:
    return Path(cfg.storage.path) / "runs"


def write(cfg: Config, manifest: dict, latest: bool = False) -> None:
    """Only replay passes latest=True: checking an old run must not move last.json."""
    directory = _directory(cfg)
    directory.mkdir(parents=True, exist_ok=True)
    text = json.dumps(manifest, indent=1)
    for name in [f"{manifest['run_id']}.json"] + (["last.json"] if latest else []):
        temporary = directory / f"{name}.{uuid.uuid4().hex}.tmp"   # two replays both write last.json
        try:
            temporary.write_text(text, encoding="utf-8")
            os.replace(temporary, directory / name)   # a reader never sees half a manifest
        finally:
            temporary.unlink(missing_ok=True)


def read(cfg: Config, run_id: str | None = None) -> dict:
    data = json.loads((_directory(cfg) / f"{run_id or 'last'}.json").read_text(encoding="utf-8"))
    for field in ("start", "end"):
        data[field] = {name: {int(p): o for p, o in offsets.items()} for name, offsets in data.get(field, {}).items()}
    return data
