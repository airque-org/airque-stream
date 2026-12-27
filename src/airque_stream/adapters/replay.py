"""Read a slice file and stamp each record with the run it belongs to."""
from __future__ import annotations

import gzip
import json
import time
from pathlib import Path
from typing import Iterable, Iterator


def read_lines(path: str | Path) -> Iterator[str]:
    opener = gzip.open if str(path).endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8") as file:
        for line in file:
            line = line.rstrip("\n")
            if line:
                yield line


def stamp(lines: Iterable[str], run_id: str, clock=lambda: int(time.time() * 1000)
          ) -> Iterator[tuple[str, str, dict | None]]:
    """(key, line, record). Lines that are not JSON objects pass unchanged for the validator."""
    for line in lines:
        try:
            record = json.loads(line)
        except (ValueError, RecursionError):
            record = None
        if not isinstance(record, dict):
            yield "", line, None
            continue
        record["run_id"] = run_id
        if "control" not in record:
            record["received_ms"] = clock()
        key = record.get("icao24")
        yield key if isinstance(key, str) else "", json.dumps(record, separators=(",", ":")), record
