"""Validate the effective topology, including imports that keep existing targets."""

import json
from contextlib import asynccontextmanager

from fastapi import HTTPException

from obs.adapters.registry import _row_to_binding
from obs.models.binding import AdapterBinding

from .contract import METRICS, validate


async def check_writer(db, owner, config, enabled):
    from .adapter import SonosConfig

    try:
        cfg = SonosConfig.model_validate(config)
        if not enabled or cfg.mode == "read":
            return
        rows = await db.fetchall("SELECT config FROM adapter_instances WHERE adapter_type='SONOS' AND enabled=1 AND id<>?", (owner,))
        for row in rows:
            other = json.loads(row["config"])
            if other.get("player_id", "").strip() == cfg.player_id and (other.get("clip_enabled") or other.get("playback") == "native"):
                raise ValueError("Player already has an enabled Sonos writer")
        for row in await db.fetchall("SELECT * FROM adapter_bindings WHERE adapter_instance_id=? AND enabled=1", (owner,)):
            validate(_row_to_binding(row), cfg.mode)
    except ValueError as exc:
        raise HTTPException(422, "Invalid Sonos writer or incompatible bindings") from exc


@asynccontextmanager
async def writer(db, kind, owner, config, enabled):
    if kind == "SONOS":
        from obs.core.registry import get_registry

        async with get_registry().external_write_lock:
            await check_writer(db, owner, config, enabled)
            yield
    else:
        yield


async def check_binding(db, kind, owner, dp_id, bid, fields):
    if not fields.get("enabled", True):
        return
    siblings = await db.fetchall(
        """SELECT adapter_type,direction,config FROM adapter_bindings WHERE datapoint_id=? AND enabled=1
        AND id<>? AND adapter_type<>'MESSAGE'""",
        (str(dp_id), str(bid)),
    )
    protected = any(
        dict(row).get("adapter_type") == "SONOS" and METRICS.get(json.loads(row["config"]).get("metric"), {}).get("mode") != "read"
        for row in siblings
    )
    if kind != "SONOS":
        if protected:
            raise HTTPException(422, "Dedicated Sonos command object")
        return
    from .adapter import SonosConfig

    try:
        row = await db.fetchone("SELECT config FROM adapter_instances WHERE id=? AND adapter_type='SONOS'", (str(owner),))
        if not row:
            raise ValueError("Missing Sonos instance")
        mode = SonosConfig.model_validate_json(row["config"]).mode
        binding = AdapterBinding.model_validate({**fields, "id": bid, "adapter_type": kind, "datapoint_id": dp_id, "adapter_instance_id": owner})
        key = validate(binding, mode)
        if protected or METRICS[key]["mode"] != "read" and siblings:
            raise ValueError("Use a dedicated object")
        if binding.direction == "DEST" and await db.fetchone(
            """SELECT 1 FROM adapter_bindings WHERE adapter_instance_id=?
             AND enabled=1 AND id<>? AND json_extract(config,'$.metric')=?""",
            (str(owner), str(bid), key),
        ):
            raise ValueError("Duplicate Sonos command")
    except ValueError as exc:
        raise HTTPException(422, "Invalid or competing Sonos binding") from exc
