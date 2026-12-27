"""Load and check the YAML configuration. Secrets only come from the environment."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

# Public on purpose: usable with synthetic records only (the pipeline enforces this).
DEMO_KEY = b"airque-stream-public-demo-key-not-a-secret"
MIN_KEY_BYTES = 32


class ConfigError(ValueError):
    pass


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)


class Circle(_Model):
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    radius_m: float = Field(gt=0)


class Airport(_Model):
    icao: str = Field(pattern=r"^[A-Z]{4}$")
    timezone: str
    ground: Circle
    air: Circle


class Source(_Model):
    kind: Literal["replay", "synthetic", "live-adsbfi", "live-adsblol"]
    path: str | None = None     # the file stream_local reads for kind: replay
    speed: float = Field(default=0, ge=0)
    stale_after_ms: int = Field(default=30_000, gt=0)
    poll_interval_s: float | None = Field(default=None, gt=0)   # live only; default depends on the source


class Gap(_Model):
    ground: int = Field(default=15_000, gt=0)
    air: int = Field(default=20_000, gt=0)


class MaxStep(_Model):
    """Above tolerance_m + speed * time between two points, the second one is a jump."""
    ground_mps: float = Field(default=120, gt=0)
    air_mps: float = Field(default=400, gt=0)
    tolerance_m: float = Field(default=25, gt=0)


class Rules(_Model):
    max_disorder_ms: int = Field(default=10_000, ge=0)
    max_gap_ms: Gap = Gap()
    max_step: MaxStep = MaxStep()


class Privacy(_Model):
    mode: Literal["strict", "internal"] = "strict"
    key_env: str = "AIRQUE_PSEUDONYM_KEY"


class Kafka(_Model):
    bootstrap: str = "localhost:29092"
    topic_prefix: str = "adsb"


class Storage(_Model):
    parquet: bool = True
    path: str = "./out"


class Bridge(_Model):
    enabled: bool = False


class Config(_Model):
    config_version: Literal[1]
    airport: Airport
    source: Source
    rules: Rules = Rules()
    privacy: Privacy = Privacy()
    kafka: Kafka = Kafka()
    storage: Storage = Storage()
    bridge: Bridge = Bridge()

    @model_validator(mode="after")
    def _checks(self):
        # Live data stays in memory: its own topics, never a file.
        if self.source.kind.startswith("live-") and (
                not self.kafka.topic_prefix.startswith("live") or self.storage.parquet):
            raise ValueError("a live source needs a topic_prefix starting with 'live' and storage.parquet: false")
        if self.source.kind.startswith("live-") and self.source.poll_interval_s is not None:
            from .adapters.live import PROVIDERS

            least = PROVIDERS[self.source.kind].min_interval_s
            if self.source.poll_interval_s < least:
                raise ValueError(f"source.poll_interval_s must be at least {least} for {self.source.kind}")
        if self.privacy.mode != "strict":
            raise ValueError("privacy.mode 'internal' is not implemented yet (Phase 2)")
        if self.bridge.enabled:
            raise ValueError("bridge is not implemented yet (Phase 2)")
        try:
            ZoneInfo(self.airport.timezone)
        except (KeyError, ValueError, OSError):   # an unknown name is a KeyError
            raise ValueError(f"unknown airport.timezone: {self.airport.timezone!r}") from None
        return self

    def topic(self, name: str) -> str:
        return f"{self.kafka.topic_prefix}.{name}.v1"

    def pseudonym_key(self) -> bytes:
        """The HMAC key. A replay of real data must bring its own key of at least 32 bytes."""
        value = os.environ.get(self.privacy.key_env, "")
        if value:
            key = value.encode()
            if len(key) < MIN_KEY_BYTES:
                raise ConfigError(f"{self.privacy.key_env} must be at least {MIN_KEY_BYTES} bytes")
            return key
        if self.source.kind == "synthetic":
            return DEMO_KEY
        raise ConfigError(f"set {self.privacy.key_env} (at least {MIN_KEY_BYTES} bytes) to process real data")


def load_config(path: str | os.PathLike | None = None) -> Config:
    """Read a YAML file (default: $AIRQUE_CONFIG). $AIRQUE_KAFKA_BOOTSTRAP overrides the broker."""
    path = path or os.environ.get("AIRQUE_CONFIG")
    if not path:
        raise ConfigError("no configuration: pass --config or set AIRQUE_CONFIG")
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ConfigError("configuration must be a YAML mapping")
    bootstrap = os.environ.get("AIRQUE_KAFKA_BOOTSTRAP")
    if bootstrap:
        data["kafka"] = {**(data.get("kafka") or {}), "bootstrap": bootstrap}
    return Config.model_validate(data)
