"""Command line: demo, slice, replay, sink, verify, live, live-verify."""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from .config import load_config


def _start_ms(text: str) -> int:
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return round(moment.timestamp() * 1000)


def cmd_demo(args):
    from .demo import run_demo

    raise SystemExit(0 if run_demo() else 1)


def cmd_slice(args):
    from .adapters import adsblol

    cfg = load_config(args.config)
    if args.airport != cfg.airport.icao:
        raise SystemExit(f"--airport {args.airport} does not match the configuration ({cfg.airport.icao})")
    began = time.time()
    counts = adsblol.cut(args.input, cfg.airport, _start_ms(args.start), args.minutes, args.out, args.workers)
    print(json.dumps({**counts, "seconds": round(time.time() - began, 1), "out": Path(args.out).name}))
    if counts["traces"] and counts["bad_traces"] == counts["traces"]:
        raise SystemExit(f"error: none of the {counts['traces']} traces could be read")
    if counts["bad_traces"]:
        print(f"warning: {counts['bad_traces']} traces could not be read and are missing from the slice",
              file=sys.stderr)


def cmd_replay(args):
    from . import runs
    from .adapters import synthetic
    from .adapters.replay import read_lines

    if args.rate < 0:
        raise SystemExit("--rate must not be negative")
    if args.load_flushes and not args.load:
        raise SystemExit("--load-flushes needs --load")
    if args.load and args.path:
        raise SystemExit("give --path or --load, not both")
    cfg = load_config(args.config)
    if args.path:
        lines, label = read_lines(args.path), Path(args.path).name
    elif cfg.source.kind != "synthetic":
        raise SystemExit("--path is required unless source.kind is synthetic")
    elif args.load:
        lines = synthetic.load(flushes=args.load_flushes)
        # With flushes the counts differ from the plain sample's, so verify gets another label.
        label = "synthetic-load-flush" if args.load_flushes else "synthetic-load"
    else:
        lines, label = synthetic.records(), "synthetic"
    manifest = runs.replay(cfg, lines, label, args.rate)
    print(f"sent {manifest['sent']} records and {manifest['controls']} control messages as {manifest['run_id']}")


def cmd_sink(args):
    from .sink import sink

    written = sink(load_config(args.config), args.run_id, args.timeout)
    print(f"parquet: {written[1]} rows in {written[0].name}" if written else "parquet disabled in storage")


def cmd_verify(args):
    from . import verify

    report = verify.verify(load_config(args.config), args.run_id, args.timeout)
    print(verify.table(report))
    print(f"seconds from replay start to complete : {report['seconds']}")
    print(f"privacy scan (state{'' if report['parquet_rows'] is None else ' + parquet'}) : {report['leaks']}")
    print(f"duplicates removed: {report['duplicates']}, conflicts: {report['conflicts']}")
    print(f"same result as an earlier run of this input : {report['matches_earlier_run']}")
    if report["failures"]:
        raise SystemExit("FAIL: " + "; ".join(report["failures"]))
    print("PASS: accounts balance, every output equals run_local, no identity found")


def cmd_live(args):
    from .live import run_live

    raise SystemExit(run_live(load_config(args.config), args.minutes))


def cmd_live_verify(args):
    from .live_verify import live_verify

    raise SystemExit(live_verify(load_config(args.config), args.minutes))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="airque-stream")
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name, function, help):
        sub = commands.add_parser(name, help=help)
        sub.add_argument("--config", help="YAML file (default: $AIRQUE_CONFIG)")
        sub.set_defaults(function=function)
        return sub

    sub = commands.add_parser("demo", help="the rules on the synthetic sample: no Docker, no network, no files")
    sub.set_defaults(function=cmd_demo)

    sub = command("slice", cmd_slice, "cut an airport/time slice from an adsb.lol release")
    sub.add_argument("--input", required=True, help="glob of the tar parts")
    sub.add_argument("--airport", required=True)
    sub.add_argument("--start", required=True, help="ISO time, UTC unless stated")
    sub.add_argument("--minutes", type=float, default=60)
    sub.add_argument("--out", required=True)
    sub.add_argument("--workers", type=int)

    sub = command("replay", cmd_replay, "send a slice (or the synthetic sample) to Kafka")
    sub.add_argument("--path")
    sub.add_argument("--load", action="store_true", help="the large synthetic sample")
    sub.add_argument("--load-flushes", type=int, default=0, help="flush controls per aircraft in that sample")
    sub.add_argument("--rate", type=float, default=0, help="messages per second (0: as fast as possible)")

    sub = command("live", cmd_live, "poll a live source into Kafka until Ctrl-C")
    sub.add_argument("--minutes", type=float, help="stop after this long (default: run until stopped)")

    sub = command("live-verify", cmd_live_verify, "reconcile a live run while it runs; start it before `live`")
    sub.add_argument("--minutes", type=float, help="fail if the run is not complete after this long")

    for name, function, help in (("sink", cmd_sink, "write the state of a run to Parquet"),
                                 ("verify", cmd_verify, "check the accounts of a run")):
        sub = command(name, function, help)
        sub.add_argument("--run-id")
        sub.add_argument("--last-run", action="store_true", help="the latest run (default)")
        sub.add_argument("--timeout", type=float, default=120)
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    args.function(args)


if __name__ == "__main__":
    main()
