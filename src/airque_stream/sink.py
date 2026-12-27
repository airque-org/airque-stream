"""Write the state messages of one run to Parquet (extra: airque-stream[parquet]).

Reads the state topic only. Writing the same run again overwrites the same file.
"""
from __future__ import annotations

import os
from pathlib import Path

from . import runs
from .accounting import dedupe_output
from .config import Config, ConfigError
from .schemas import StateV1


def parquet_path(cfg: Config, run_id: str) -> Path:
    return Path(cfg.storage.path) / "state" / f"state.v1-{run_id}.parquet"


# Licence and attribution per value of StateV1.source. They travel with the file (see ATTRIBUTION.md).
LICENCES = {"adsb.lol": ("ODbL-1.0", "adsb.lol contributors, https://opendatacommons.org/licenses/odbl/1-0/"),
            "synthetic": ("synthetic", "invented records of airque-stream")}


def provenance(states: list[dict]) -> dict[str, str]:
    sources = sorted({s["source"] for s in states})
    unknown = [source for source in sources if source not in LICENCES]
    if unknown:   # data must not leave without a known licence
        raise ValueError(f"no licence is recorded for source: {', '.join(unknown)}")
    known = [LICENCES[source] for source in sources]
    return {"airque.source": ", ".join(sources), "airque.license": ", ".join(k[0] for k in known),
            "airque.attribution": "; ".join(k[1] for k in known)}


def write_parquet(states: list[dict], path: Path) -> int:
    import pyarrow as pa
    import pyarrow.parquet as pq

    text, number, integer = pa.string(), pa.float64(), pa.int64()
    types = {"schema_version": integer, "t_ms": integer, "received_ms": integer, "lon_deg": number,
             "lat_deg": number, "height_source_m": number, "height_normal_m": number,
             "heading_deg_true": number, "ground_speed_mps": number, "vertical_rate_mps": number,
             "quality_flags": pa.list_(text)}
    kept, _, conflicts = dedupe_output(states)
    if conflicts:
        raise ValueError(f"{conflicts} repeated states differ in content: not writing {path.name}")
    ordered = sorted(kept, key=lambda s: (s["t_ms"], s["aircraft_id"]))
    schema = pa.schema([(name, types.get(name, text)) for name in StateV1.model_fields],
                       metadata=provenance(ordered))
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    pq.write_table(pa.Table.from_pylist(ordered, schema=schema), temporary)
    os.replace(temporary, path)   # never leave half a file under the final name
    return len(ordered)


def sink(cfg: Config, run_id: str | None = None, timeout: float = 120) -> tuple[Path, int] | None:
    from .verify import read_run

    if cfg.source.kind.startswith("live-"):
        raise ConfigError("live data is never written to Parquet")
    if not cfg.storage.parquet:
        return None
    manifest = runs.require_sent(runs.read(cfg, run_id))
    data = read_run(cfg, manifest, timeout)
    if "short" in data:
        raise TimeoutError(f"only {data['short']} / {manifest['sent']} records have an output: not writing Parquet")
    states = data["state"]
    path = parquet_path(cfg, manifest["run_id"])
    rows = write_parquet(states, path)
    runs.write(cfg, manifest)
    return path, rows
