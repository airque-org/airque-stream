"""Write the state messages of one run to Parquet (extra: airque-stream[parquet]).

Reads the state topic only. Writing the same run again overwrites the same file.
"""
from __future__ import annotations

import os
from pathlib import Path

from . import runs
from .accounting import dedupe_output
from .config import Config
from .schemas import StateV1


def parquet_path(cfg: Config, run_id: str) -> Path:
    return Path(cfg.storage.path) / "state" / f"state.v1-{run_id}.parquet"


def write_parquet(states: list[dict], path: Path) -> int:
    import pyarrow as pa
    import pyarrow.parquet as pq

    text, number, integer = pa.string(), pa.float64(), pa.int64()
    types = {"schema_version": integer, "t_ms": integer, "received_ms": integer, "lon_deg": number,
             "lat_deg": number, "height_source_m": number, "height_normal_m": number,
             "heading_deg_true": number, "ground_speed_mps": number, "vertical_rate_mps": number,
             "quality_flags": pa.list_(text)}
    schema = pa.schema([(name, types.get(name, text)) for name in StateV1.model_fields])
    ordered = sorted(dedupe_output(states)[0], key=lambda s: (s["t_ms"], s["aircraft_id"]))
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    pq.write_table(pa.Table.from_pylist(ordered, schema=schema), temporary)
    os.replace(temporary, path)   # never leave half a file under the final name
    return len(ordered)


def sink(cfg: Config, run_id: str | None = None, timeout: float = 120) -> tuple[Path, int] | None:
    from .verify import read_run

    if not cfg.storage.parquet:
        return None
    manifest = runs.read(cfg, run_id)
    states = read_run(cfg, manifest, timeout)["state"]
    path = parquet_path(cfg, manifest["run_id"])
    rows = write_parquet(states, path)
    runs.write(cfg, manifest)
    return path, rows
