"""Check one replay run: raw = state + dlq + audit, Flink equals run_local, no identity leaks."""
from __future__ import annotations

import hashlib
import hmac
import json
import time
from collections import Counter
from pathlib import Path

from . import privacy_scan, runs
from .adapters import synthetic
from .config import Config
from .rules.pipeline import FATAL_REASONS, run_local

OUTPUTS = ("state", "dlq", "audit")
VOLATILE = ("received_ms",)


def read_run(cfg: Config, manifest: dict, timeout: float = 120) -> dict[str, list]:
    """Wait until the accounts balance (the job never ends by itself), then read the run."""
    from . import kafka_io

    broker, run_id, start = cfg.kafka.bootstrap, manifest["run_id"], manifest["start"]

    def read(name):
        topic = cfg.topic(name)
        return kafka_io.read_range(broker, topic, start[name], kafka_io.end_offsets(broker, topic))

    deadline = time.time() + timeout
    while True:
        produced = sum(
            sum(kafka_io.end_offsets(broker, cfg.topic(name)).values()) - sum(start[name].values())
            for name in OUTPUTS)
        if produced >= manifest["sent"]:
            break
        if time.time() > deadline:
            raise TimeoutError(f"only {produced} of {manifest['sent']} records arrived after {timeout:.0f} s")
        time.sleep(1)
    manifest.setdefault("seconds", round(time.time() - manifest["started"], 1))
    time.sleep(2)   # anything beyond the expected count must show up in the accounts
    data = {"raw": read("raw")}
    for name in OUTPUTS:
        records = [json.loads(value) for value in read(name)]
        # A line that was not JSON carries no run_id.
        data[name] = [r for r in records if r["run_id"] == run_id or (name == "dlq" and r["run_id"] is None)]
    return data


def _canonical(states, ignore) -> Counter:
    return Counter(json.dumps({k: v for k, v in s.items() if k not in ignore}, sort_keys=True) for s in states)


def check(cfg: Config, data: dict, sent: int, label: str, parquet_rows: list | None = None) -> dict:
    """Pure comparison of what Flink wrote with what run_local makes of the same raw lines."""
    local = run_local(cfg, data["raw"])
    reasons = Counter(r["reason"] for r in (*data["dlq"], *data["audit"]))
    kept = len(data["state"])
    failures = []
    if len(data["raw"]) != sent:
        failures.append(f"raw topic holds {len(data['raw'])} records, {sent} were sent")
    if len(data["raw"]) != kept + len(data["dlq"]) + len(data["audit"]):
        failures.append("raw != state + dlq + audit")
    if _canonical(data["state"], VOLATILE) != _canonical([s.model_dump() for s in local.states], VOLATILE):
        failures.append("Flink state differs from run_local state")
    if dict(reasons) != local.dropped:
        failures.append("Flink drop reasons differ from run_local")
    if any(reason in reasons for reason in FATAL_REASONS):
        failures.append("the job reported a program or setup error: " + ", ".join(FATAL_REASONS))
    if label == "synthetic" and (kept != synthetic.EXPECTED_STATES or dict(reasons) != synthetic.EXPECTED_REASONS):
        failures.append("counts differ from the synthetic sample's known numbers")
    public = data["state"] + (parquet_rows or [])
    found = privacy_scan.leaks(data["raw"], public)
    if any(found.values()):
        failures.append("real identity found in the public output")
    digest = hashlib.sha256("\n".join(sorted(_canonical(data["state"], (*VOLATILE, "run_id")).elements()))
                            .encode()).hexdigest()
    return {"raw": len(data["raw"]), "state": kept, "dlq": len(data["dlq"]), "audit": len(data["audit"]),
            "dlq_reasons": dict(Counter(r["reason"] for r in data["dlq"])),
            "audit_reasons": dict(Counter(r["reason"] for r in data["audit"])),
            "leaks": found, "parquet_rows": None if parquet_rows is None else len(parquet_rows),
            "digest": digest, "failures": failures}


def context(cfg: Config, raw_lines) -> str:
    """Two runs are comparable only with the same input, airport and key."""
    def stable(line):
        try:
            record = json.loads(line)
            return json.dumps({k: v for k, v in record.items() if k not in ("run_id", "received_ms")}, sort_keys=True)
        except (ValueError, TypeError, AttributeError, RecursionError):
            return line or ""

    text = cfg.airport.model_dump_json() + "\n".join(sorted(map(stable, raw_lines)))
    return hmac.new(cfg.pseudonym_key(), text.encode(), hashlib.sha256).hexdigest()


def compare_runs(current: str, digest: str, earlier: list[dict]) -> bool | None:
    """None when no comparable earlier run exists."""
    same = [m["digest"] == digest for m in earlier if m.get("context") == current and "digest" in m]
    return all(same) if same else None


def table(report: dict) -> str:
    total = report["raw"] or 1
    rows = [("raw (received)", report["raw"]), ("kept (state)", report["state"])]
    for title, key in (("dead letter", "dlq_reasons"), ("dropped", "audit_reasons")):
        rows += [(f"{title}: {reason}", n) for reason, n in sorted(report[key].items(), key=lambda x: (-x[1], x[0]))]
    lines = [f"{name:<34}{n:>9}{n / total:>8.1%}" for name, n in rows]
    lines.append(f"raw = state + dlq + audit : {report['raw']} = {report['state']} + {report['dlq']} + {report['audit']}")
    return "\n".join(lines)


def verify(cfg: Config, run_id: str | None = None, timeout: float = 120) -> dict:
    from .sink import parquet_path

    manifest = runs.read(cfg, run_id)
    data = read_run(cfg, manifest, timeout)
    path = parquet_path(cfg, manifest["run_id"])
    rows = None
    if path.exists():
        import pyarrow.parquet as pq

        rows = pq.read_table(path).to_pylist()
    report = check(cfg, data, manifest["sent"], manifest["input"], rows)
    earlier = [json.loads(p.read_text(encoding="utf-8"))
               for p in Path(path).parents[1].joinpath("runs").glob("run-*.json") if p.stem != manifest["run_id"]]
    current = context(cfg, data["raw"])
    report["matches_earlier_run"] = compare_runs(current, report["digest"], earlier)
    if report["matches_earlier_run"] is False:
        report["failures"].append("result differs from an earlier run of the same input")
    report["seconds"] = manifest["seconds"]
    if not report["failures"]:
        manifest.update(digest=report["digest"], context=current)
    runs.write(cfg, manifest)
    return report
