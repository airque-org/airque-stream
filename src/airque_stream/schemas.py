"""Data contracts. RawV1, DlqV1 and AuditV1 are internal; StateV1 is the only public one."""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class _Model(BaseModel):
    # allow_inf_nan=False: NaN and Infinity are bad data, not numbers.
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, hide_input_in_errors=True)


class Meta(_Model):
    """Facts about the whole aircraft. Contains real identity."""
    type_code: str | None = None
    db_flags: int = Field(default=0, ge=0)
    category: str | None = None
    callsigns: list[str] = []
    registration: str | None = None


class Point(_Model):
    """One observation in source units (feet, knots, feet per minute)."""
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    ground: bool
    alt_baro_ft: float | None = Field(default=None, ge=-2000, le=100_000)
    geom_alt_ft: float | None = Field(default=None, ge=-2000, le=100_000)
    gs_kt: float | None = Field(default=None, ge=0, le=1500)
    track_deg: float | None = Field(default=None, ge=0, le=360)
    vert_rate_fpm: float | None = Field(default=None, ge=-40_000, le=40_000)
    flags: int = Field(default=0, ge=0)
    position_source: str | None = None
    position_age_ms: int | None = Field(default=None, ge=0)   # live only: how old the position was


class RawV1(_Model):
    """Internal: carries the real aircraft identity."""
    schema_version: Literal[1]
    run_id: str = Field(min_length=1)
    event_id: str = Field(pattern=r"^(?:[es][0-9]{8,12}|l[0-9]{22})$")   # slice/synthetic, live
    source: str = Field(min_length=1)
    license: str
    icao24: str = Field(pattern=r"^~?[0-9a-f]{6}$")
    t_ms: int = Field(gt=946_684_800_000, lt=4_102_444_800_000)   # 2000 .. 2100
    received_ms: int = Field(ge=0)
    now_ms: int | None = Field(default=None, ge=0)   # live only: the source's clock at this response
    meta: Meta
    point: Point


class ControlV1(_Model):
    """Internal: releases the buffered points of one aircraft. "end" also forgets the aircraft."""
    schema_version: Literal[1] = 1
    control: Literal["end", "flush"]
    run_id: str = Field(min_length=1)
    icao24: str = Field(pattern=r"^~?[0-9a-f]{6}$")


class SourceStatusV1(_Model):
    """Whether the source delivers. A poller also sends it as a heartbeat through raw to status."""
    schema_version: Literal[1] = 1
    control: Literal["status"] = "status"
    run_id: str
    airport: str
    source: str
    status: Literal["ok", "stale", "ended"]
    sent_ms: int | None = None        # when the heartbeat left the sender
    records_sent: int | None = None   # raw records sent so far in this run
    at_ms: int                    # when the status changed
    last_data_ms: int | None      # time of the last valid data
    detail: str | None = None


class StateV1(_Model):
    """The public output. Fields and units follow a downstream replay viewer."""
    schema_version: Literal[1] = 1
    run_id: str
    event_id: str
    airport: str
    aircraft_id: str = Field(pattern=r"^[A-Z]{4}-[0-9]{8}-A[0-9]{12}$")
    aircraft_class: str
    type_code: str
    segment_id: str
    t_ms: int
    lon_deg: float
    lat_deg: float
    surface: Literal["air", "ground"]
    height_source_m: float | None
    height_source_reference: Literal["pressure", "wgs84_ellipsoid", "unknown"]
    height_normal_m: float | None = None      # reserved, not filled yet
    height_method: str | None = None          # reserved, not filled yet
    heading_deg_true: float | None = Field(ge=0, lt=360)
    ground_speed_mps: float | None = Field(ge=0)
    phase: str = "unknown"
    provenance: Literal["observed", "simulated"]
    method_id: str
    vertical_rate_mps: float | None
    source: str
    received_ms: int
    quality_flags: list[str] = []


class DlqV1(_Model):
    """Internal: a record that could not be read. `raw` may contain real identity."""
    schema_version: Literal[1] = 1
    run_id: str | None
    event_id: str | None
    reason: str
    raw: str
    raw_ref: str | None = None   # raw-<partition>-<offset>


class AuditV1(_Model):
    """Internal: a record dropped on purpose. No identity."""
    schema_version: Literal[1] = 1
    run_id: str
    event_id: str
    reason: str


def state_json_schema() -> dict:
    return {"$schema": "https://json-schema.org/draft/2020-12/schema",
            **StateV1.model_json_schema(mode="serialization")}


def source_status_json_schema() -> dict:
    return {"$schema": "https://json-schema.org/draft/2020-12/schema",
            **SourceStatusV1.model_json_schema(mode="serialization")}
