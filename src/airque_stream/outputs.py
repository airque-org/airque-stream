"""save() and forward(): live states into a file or to another application, without writing a loop.

Both take only sources whose licence allows storing and passing on, which of the built-in ones is
adsb.lol (ODbL 1.0). Both take the airport options of stream().
"""
from __future__ import annotations

import csv
import sys
import time
from collections.abc import Callable
from pathlib import Path

from .schemas import StateV1
from .viewer import SOURCES, stream

SHARABLE = ("adsb.lol",)
NOTICE = ("Aircraft data: adsb.lol contributors (https://adsb.lol), Open Database License (ODbL) 1.0\n"
          "https://opendatacommons.org/licenses/odbl/1-0/\n"
          "Processed by airque-stream. If you share this data or a database made from it, keep this notice\n"
          "and offer it under the same licence.\n")
BATCH = 100          # forward(): at most this many states in one send
TIMEOUT_S = 10


def _check(source: str, options: dict) -> None:
    if "fields" in options:
        raise ValueError("fields is an option of stream() only")
    if source not in SHARABLE:
        allowed = ", ".join(SHARABLE)
        why = f": {SOURCES[source]['terms']}" if source in SOURCES else ""
        raise ValueError(f"only {allowed} data may be stored or passed on, not {source}{why}")


def save(path: str | Path, airport: str = "EDDF", minutes: float | None = 5, *,
         source: str = "adsb.lol", **options) -> int:
    """Append live states to a file until `minutes` are over or you stop it. Returns how many.

    save("eddf.csv")                          # five minutes around EDDF
    save("eddf.jsonl", minutes=60, every=30)  # one JSON object per line

    The name ends in .csv or .jsonl. The licence notice goes into `<file>.LICENSE.txt` next to it;
    keep the two together. `options` are those of stream() (every, radius_km, lat, lon, timezone).
    """
    _check(source, options)
    path = Path(path)
    kind = path.suffix.lower()
    if kind not in (".csv", ".jsonl"):
        raise ValueError("the file name must end in .csv or .jsonl")
    states = stream(airport, minutes, source=source, **options)   # fails here, before a file is made
    path.parent.mkdir(parents=True, exist_ok=True)
    Path(f"{path}.LICENSE.txt").write_text(NOTICE, encoding="utf-8")
    count = 0
    with path.open("a", encoding="utf-8", newline="") as file:
        if kind == ".csv":
            table = csv.DictWriter(file, fieldnames=list(StateV1.model_fields))
            if file.tell() == 0:
                table.writeheader()
        try:
            for state in states:
                if kind == ".csv":
                    row = state.model_dump(mode="json")
                    row["quality_flags"] = ";".join(row["quality_flags"])
                    table.writerow(row)
                else:
                    file.write(state.model_dump_json() + "\n")
                file.flush()
                count += 1
        except KeyboardInterrupt:
            print("stopped", file=sys.stderr)
    return count


def _poster(url: str, headers: dict | None) -> Callable[[dict], None]:
    import httpx

    def post(message: dict) -> None:
        # no redirects: they could take the data and the headers somewhere else
        response = httpx.post(url, json=message, headers=headers, timeout=TIMEOUT_S, follow_redirects=False)
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f"http {response.status_code}")

    return post


def forward(to: str | Callable[[dict], None], airport: str = "EDDF", minutes: float | None = None, *,
            source: str = "adsb.lol", headers: dict | None = None, transport=None, clock=time.time,
            sleep=time.sleep, **options) -> dict[str, int]:
    """Send live states to your application until `minutes` are over or you stop it.

    forward("http://localhost:8000/positions")   # HTTP POST with JSON
    forward(my_function)                         # or call your own function

    Each message is {"source", "license", "attribution", "states": [...]} with at most 100 states,
    sent about once per request to the source. `headers` go with each POST (for a token). A message
    that fails is reported and dropped, not sent again. Returns {"sent": n, "failed": n} in states.
    """
    _check(source, options)
    if isinstance(to, str) and not to.startswith(("http://", "https://")):
        raise ValueError("give an http:// or https:// address, or a function")
    send = _poster(to, headers) if isinstance(to, str) else to
    waiting, counts = [], {"sent": 0, "failed": 0}

    def flush(*_) -> None:
        while waiting:
            batch = waiting[:BATCH]
            del waiting[:BATCH]
            try:
                send({"source": source, "license": "ODbL-1.0",
                      "attribution": "adsb.lol contributors (https://adsb.lol)", "states": batch})
                counts["sent"] += len(batch)
            except Exception as error:   # its message may carry the address or a token: the type only
                counts["failed"] += len(batch)
                what = str(error) if str(error).startswith("http ") else type(error).__name__
                print(f"could not send {len(batch)} states: {what}", file=sys.stderr)

    states = stream(airport, minutes, source=source, on_status=flush, transport=transport, clock=clock,
                    sleep=sleep, **options)   # the heartbeats send what is waiting
    try:
        for state in states:
            waiting.append(state.model_dump(mode="json"))
            if len(waiting) >= BATCH:
                flush()
    except KeyboardInterrupt:
        print("stopped", file=sys.stderr)
    flush()
    return counts
