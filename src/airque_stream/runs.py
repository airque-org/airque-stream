"""One replay = one run. The manifest in <storage>/runs/ says where its messages start."""
from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .adapters.replay import stamp
from .config import DEMO_KEY, Config, ConfigError

TOPICS = ("raw", "state", "dlq", "audit")


def new_run_id() -> str:
    return f"run-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:12]}"


def replay(cfg: Config, lines, label: str) -> dict:
    """Send one input to the raw topic and write the run manifest."""
    from . import kafka_io

    demo = cfg.pseudonym_key() == DEMO_KEY
    run_id, broker = new_run_id(), cfg.kafka.bootstrap
    start = {name: kafka_io.end_offsets(broker, cfg.topic(name)) for name in TOPICS}

    def messages():
        previous = None
        for key, line, record in stamp(lines, run_id):
            if record is not None:
                if demo and record.get("source") != "synthetic":
                    raise ConfigError("the public demo key must not be used on real data")
                t_ms = record.get("t_ms")
                if cfg.source.speed and isinstance(t_ms, int):
                    if previous is not None and t_ms > previous:
                        time.sleep((t_ms - previous) / 1000 / cfg.source.speed)
                    previous = max(previous or t_ms, t_ms)
            yield key, line

    began = time.time()
    sent = kafka_io.produce(broker, cfg.topic("raw"), messages())
    manifest = {"run_id": run_id, "input": label, "sent": sent, "started": began, "start": start}
    write(cfg, manifest)
    return manifest


def _directory(cfg: Config) -> Path:
    return Path(cfg.storage.path) / "runs"


def write(cfg: Config, manifest: dict) -> None:
    directory = _directory(cfg)
    directory.mkdir(parents=True, exist_ok=True)
    text = json.dumps(manifest, indent=1)
    (directory / f"{manifest['run_id']}.json").write_text(text, encoding="utf-8")
    (directory / "last.json").write_text(text, encoding="utf-8")


def read(cfg: Config, run_id: str | None = None) -> dict:
    data = json.loads((_directory(cfg) / f"{run_id or 'last'}.json").read_text(encoding="utf-8"))
    data["start"] = {name: {int(p): o for p, o in offsets.items()} for name, offsets in data["start"].items()}
    return data
