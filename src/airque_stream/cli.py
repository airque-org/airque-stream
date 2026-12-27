"""Command line: slice, replay (verify and sink are added with the Flink job)."""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from .config import load_config


def _start_ms(text: str) -> int:
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return round(moment.timestamp() * 1000)


def cmd_slice(args):
    from .adapters import adsblol

    cfg = load_config(args.config)
    if args.airport != cfg.airport.icao:
        raise SystemExit(f"--airport {args.airport} does not match the configuration ({cfg.airport.icao})")
    began = time.time()
    counts = adsblol.cut(args.input, cfg.airport, _start_ms(args.start), args.minutes, args.out, args.workers)
    print(json.dumps({**counts, "seconds": round(time.time() - began, 1), "out": Path(args.out).name}))


def cmd_replay(args):
    from . import runs
    from .adapters import synthetic
    from .adapters.replay import read_lines

    cfg = load_config(args.config)
    if args.path:
        manifest = runs.replay(cfg, read_lines(args.path), Path(args.path).name)
    elif cfg.source.kind == "synthetic":
        manifest = runs.replay(cfg, synthetic.records(), "synthetic")
    else:
        raise SystemExit("--path is required unless source.kind is synthetic")
    print(f"sent {manifest['sent']} records as {manifest['run_id']}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="airque-stream")
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name, function, help):
        sub = commands.add_parser(name, help=help)
        sub.add_argument("--config", help="YAML file (default: $AIRQUE_CONFIG)")
        sub.set_defaults(function=function)
        return sub

    sub = command("slice", cmd_slice, "cut an airport/time slice from an adsb.lol release")
    sub.add_argument("--input", required=True, help="glob of the tar parts")
    sub.add_argument("--airport", required=True)
    sub.add_argument("--start", required=True, help="ISO time, UTC unless stated")
    sub.add_argument("--minutes", type=float, default=60)
    sub.add_argument("--out", required=True)
    sub.add_argument("--workers", type=int)

    sub = command("replay", cmd_replay, "send a slice (or the synthetic sample) to Kafka")
    sub.add_argument("--path")
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    args.function(args)


if __name__ == "__main__":
    main()
