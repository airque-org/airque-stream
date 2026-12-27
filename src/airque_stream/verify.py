"""Check one replay run: raw = state + dlq + audit, Flink equals run_local, no identity leaks."""
from __future__ import annotations

import hashlib
import hmac
import json
import re
import time
from collections import Counter
from pathlib import Path

from . import privacy_scan, runs
from .accounting import Ledger, dedupe_output, output_id, segments, step_violations
from .adapters import synthetic
from .config import Config
from .rules.normalize import METHOD_ID
from .rules.pipeline import FATAL_REASONS
from .rules.source_status import replay_statuses

OUTPUTS = ("state", "dlq", "audit")
VOLATILE = ("received_ms",)
RAW_REF = re.compile(r"raw-([0-9]+)-([0-9]+)")


def _belongs(record: dict, name: str, run_id: str, raw_start: dict, raw_end: dict | None = None) -> bool:
    if record.get("run_id") == run_id:
        return True
    # A line that was not JSON carries no run_id: it is ours if its raw offset is after the start.
    found = RAW_REF.fullmatch(str(record.get("raw_ref")))
    if name != "dlq" or record.get("run_id") is not None or not found:
        return False
    partition, offset = int(found[1]), int(found[2])
    end = float("inf") if raw_end is None else raw_end.get(partition, 0)
    return raw_start.get(partition, 0) <= offset < end


def collect(stream, names: dict[str, str], manifest: dict, timeout: float, clock=time.time) -> dict:
    """Gather this run's outputs until every record sent has one, or the time is up.

    `stream` yields (topic, key, value), and None when nothing is waiting. After a timeout the
    result carries "short": the number of records that did get an output.
    """
    run_id, raw_start = manifest["run_id"], manifest["start"]["raw"]
    raw_end = manifest.get("end", {}).get("raw")
    data = {name: [] for name in (*OUTPUTS, "state_keys")}
    seen, complete_at, deadline = set(), None, clock() + timeout
    for message in stream:
        if message:
            topic, key, value = message
            name, record = names[topic], json.loads(value)
            if _belongs(record, name, run_id, raw_start, raw_end):
                data[name].append(record)
                seen.add(output_id(record))
                if name == "state":
                    data["state_keys"].append(key)
        if complete_at is None and len(seen) >= manifest["sent"]:
            complete_at = clock()
            manifest.setdefault("seconds", round(complete_at - manifest["started"], 1))
        if complete_at is not None and clock() - complete_at >= 2:   # anything extra must show up in the accounts
            break
        if complete_at is None and clock() > deadline:
            data["short"] = len(seen)
            break
    return data


def read_run(cfg: Config, manifest: dict, timeout: float = 120) -> dict[str, list]:
    """Follow the outputs (the job never ends by itself), then read this run's raw records."""
    from . import kafka_io

    broker, start = cfg.kafka.bootstrap, manifest["start"]
    names = {cfg.topic(name): name for name in OUTPUTS}
    stream = kafka_io.follow(broker, {topic: start[name] for topic, name in names.items()})
    data = collect(stream, names, manifest, timeout)
    stream.close()
    data["raw"] = [(value, f"raw-{p}-{o}") for p, o, _, value in
                   kafka_io.read_range(broker, cfg.topic("raw"), start["raw"], manifest["end"]["raw"])]
    return data


def _canonical(states, ignore) -> Counter:
    return Counter(json.dumps({k: v for k, v in s.items() if k not in ignore}, sort_keys=True) for s in states)


def check(cfg: Config, data: dict, sent: int, label: str, parquet_rows: list | None = None) -> dict:
    """Record by record comparison of what Flink wrote with the rules applied to the same raw lines."""
    ledger = Ledger(cfg, cfg.pseudonym_key())
    for line, raw_ref in data["raw"]:
        ledger.raw(line, raw_ref)
    for name in OUTPUTS:
        for record in data[name]:
            ledger.output(name, record)
    report = ledger.report()
    reasons = {**report["dlq_reasons"], **report["audit_reasons"]}
    states = dedupe_output(data["state"])[0]
    failures = []
    if "short" in data:
        failures.append(f"timed out: only {data['short']} / {sent} records have an output")
    if report["raw"] != sent:
        failures.append(f"raw topic holds {report['raw']} records, {sent} were sent")
    if report["raw"] != report["state"] + report["dlq"] + report["audit"]:
        failures.append("raw != state + dlq + audit")
    if report["missing"] or report["unexpected"]:
        failures.append(f"output differs from run_local: {report['missing']} missing, {report['unexpected']} unexpected")
    if report["conflicts"]:
        failures.append(f"{report['conflicts']} repeated outputs with different content")
    if report["raw_duplicates"]:
        failures.append(f"the input repeats an event_id {report['raw_duplicates']} times")
    if fatal := [reason for reason in FATAL_REASONS if reason in reasons]:
        failures.append("the job reported a program or setup error: " + ", ".join(fatal))
    lines = [line for line, _ in data["raw"]]
    outages = replay_statuses(lines, cfg.airport.icao, cfg.source.stale_after_ms, data.get("run_id"))
    pieces = segments(states)
    shape = {"aircraft": len({s["aircraft_id"] for s in states}), "segments": len(pieces),
             "single_point_segments": sum(len(points) == 1 for points in pieces.values()),
             "flags": dict(sorted(Counter(f for s in states for f in s["quality_flags"]
                                          if f != "after_signal_gap").items())),
             "stale": sum(event.status == "stale" for event in outages),
             "step_violations": step_violations(cfg, states)}
    if shape["step_violations"]:
        failures.append(f"{shape['step_violations']} neighbouring points in one segment break the step rule")
    known = {"synthetic": {"states": synthetic.EXPECTED_STATES, "reasons": synthetic.EXPECTED_REASONS,
                           "shape": synthetic.EXPECTED_SHAPE},
             "synthetic-load": synthetic.EXPECTED_LOAD}.get(label)
    if known and (report["state"] != known["states"] or reasons != known["reasons"]
                  or {k: shape[k] for k in known["shape"]} != known["shape"]):
        failures.append("counts differ from the synthetic sample's known numbers")
    public = data["state"] + [data.get("state_keys", [])] + (parquet_rows or [])
    found = privacy_scan.leaks(lines, public)
    if any(found.values()):
        failures.append("real identity found in the public output")
    digest = hashlib.sha256("\n".join(sorted(_canonical(states, (*VOLATILE, "run_id")).elements()))
                            .encode()).hexdigest()
    return {**report, **shape, "source_status": [event.model_dump() for event in outages], "leaks": found, "parquet_rows": None if parquet_rows is None else len(parquet_rows),
            "digest": digest, "failures": failures}


def context(cfg: Config, raw_lines) -> str:
    """Two runs are comparable only with the same input, airport, rules and key."""
    def stable(line):
        try:
            record = json.loads(line)
            return json.dumps({k: v for k, v in record.items() if k not in ("run_id", "received_ms")}, sort_keys=True)
        except (ValueError, TypeError, AttributeError, RecursionError):
            return line or ""

    text = cfg.airport.model_dump_json() + cfg.rules.model_dump_json() + METHOD_ID + "\n".join(sorted(map(stable, raw_lines)))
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
    lines.append(f"control messages : {report['controls']}, source outages : {report['stale']}")
    lines.append(f"aircraft : {report['aircraft']}, segments : {report['segments']} "
                 f"({report['single_point_segments']} of one point), step rule violations : {report['step_violations']}")
    lines.append("segment flags : " + (", ".join(f"{k} {n}" for k, n in report["flags"].items()) or "none"))
    return "\n".join(lines)


def verify(cfg: Config, run_id: str | None = None, timeout: float = 120) -> dict:
    from .sink import parquet_path

    manifest = runs.require_sent(runs.read(cfg, run_id))
    data = {**read_run(cfg, manifest, timeout), "run_id": manifest["run_id"]}
    path = parquet_path(cfg, manifest["run_id"])
    rows = None
    if path.exists():
        import pyarrow.parquet as pq

        rows = pq.read_table(path).to_pylist()
    report = check(cfg, data, manifest["sent"], manifest["input"], rows)
    earlier = [json.loads(p.read_text(encoding="utf-8"))
               for p in Path(path).parents[1].joinpath("runs").glob("run-*.json") if p.stem != manifest["run_id"]]
    current = context(cfg, [line for line, _ in data["raw"]])
    report["matches_earlier_run"] = compare_runs(current, report["digest"], earlier)
    if report["matches_earlier_run"] is False:
        report["failures"].append("result differs from an earlier run of the same input")
    if report["controls"] != manifest["controls"]:
        report["failures"].append(f"{manifest['controls']} control messages sent, {report['controls']} in the raw topic")
    if report["source_status"] != manifest["source_status"]:
        report["failures"].append("source outages differ between replay and the raw topic")
    report["seconds"] = manifest.get("seconds")   # None: never complete
    if not report["failures"]:
        manifest.update(digest=report["digest"], context=current)
    runs.write(cfg, manifest)
    return report
