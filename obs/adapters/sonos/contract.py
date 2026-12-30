"""Shared binding metadata and the bounded wire format for a single player."""

import json
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from obs.core.system_datapoints import is_system_datapoint
from obs.models.binding import AdapterBinding


def metric(kind="STRING", direction="SOURCE", mode="read"):
    return {"type": kind, "direction": direction, "mode": mode}


METRICS = {
    "available": metric("BOOLEAN"),
    "transport": metric(),
    "volume": metric("INTEGER"),
    "mute": metric("BOOLEAN"),
    "group_members": metric(),
    "audio_clip": metric(),
    "clip_play": metric("INTEGER", "DEST", "fixed"),
    "clip_cancel": metric("INTEGER", "DEST", "fixed"),
    "clip_status": metric(mode="fixed"),
    "audio_request": metric(direction="DEST", mode="native"),
    "audio_cancel": metric(direction="DEST", mode="native"),
    "audio_status": metric(mode="native"),
    "audio_ready": metric(mode="native"),
}


class SonosBindingConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", json_schema_extra={"metrics": METRICS})
    metric: str = Field(json_schema_extra={"enum": list(METRICS)})

    @model_validator(mode="after")
    def check_metric(self):
        if self.metric not in METRICS:
            raise ValueError("Unknown Sonos metric")
        return self


def validate(binding: AdapterBinding, mode: str, kind: str | None = None):
    key = SonosBindingConfig.model_validate(binding.config).metric
    spec = METRICS[key]
    if binding.adapter_type != "SONOS" or binding.direction != spec["direction"] or kind is not None and kind != spec["type"]:
        raise ValueError(f"SONOS requires {spec['type']} {spec['direction']}")
    if spec["mode"] != "read":
        if any(
            (
                binding.send_on_change,
                binding.send_throttle_ms,
                binding.send_min_delta is not None,
                binding.send_min_delta_pct is not None,
                binding.value_formula,
                binding.value_map,
                is_system_datapoint(binding.datapoint_id),
            )
        ):
            raise ValueError("Use a dedicated unfiltered Sonos object")
        if binding.enabled and mode != "read" and mode != spec["mode"]:
            raise ValueError("Incompatible Sonos mode")
    return key


class Scope(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)
    v: int = Field(ge=1, le=1)
    session: str = Field(pattern=r"^[0-9a-f]{32}$")
    episode: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    order: int = Field(gt=0, lt=2**53)


class Play(Scope):
    start_by: str = Field(pattern=r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?Z$")
    priority: int = Field(ge=0, le=255)
    media_id: str = Field(pattern=r"^clip_[0-9a-f]{32}$")
    volume: int = Field(ge=1, le=100)

    @property
    def deadline(self):
        return datetime.fromisoformat(self.start_by)


class Cancel(Scope):
    op: Literal["cancel"]


class Close(BaseModel):
    model_config = Scope.model_config
    v: int = Field(ge=1, le=1)
    session: str = Field(pattern=r"^[0-9a-f]{32}$")
    episode: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    op: Literal["close"]


def unique(items):
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("Duplicate field")
    return result


def parse(value, play):
    if not isinstance(value, str) or len(value.encode()) > 2048:
        raise ValueError("Expected a short JSON string")
    data = json.loads(value, object_pairs_hook=unique)
    if play:
        item = Play.model_validate(data)
        datetime.fromisoformat(item.start_by)
        return item
    if isinstance(data, dict) and data.get("op") == "close":
        return Close.model_validate(data)
    return Cancel.model_validate(data)


def now():
    return datetime.now(UTC)
