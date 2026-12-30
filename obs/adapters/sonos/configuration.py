"""Validate the effective topology, including imports that keep existing targets."""

import json
from contextlib import asynccontextmanager

from fastapi import HTTPException

from obs.adapters.registry import _row_to_binding
from obs.models.binding import AdapterBinding

from .contract import METRICS, validate


async def check_writer(db, owner, config, enabled):
    from .adapter import SonosConfig, playback_available

    try:
        cfg = SonosConfig.model_validate(config)
        if not enabled or cfg.playback == "read":
            return
        # Disabling a saved writer must still work if its client disappeared.
        if not playback_available():
            raise ValueError("AudioClip requires a non-replaying client")
        rows = await db.fetchall("SELECT config FROM adapter_instances WHERE adapter_type='SONOS' AND enabled=1 AND id<>?", (owner,))
        for row in rows:
            other = json.loads(row["config"])
            if other.get("player_id", "").strip() == cfg.player_id and other.get("playback") == "native":
                raise ValueError("Player already has an enabled Sonos writer")
        for row in await db.fetchall("SELECT * FROM adapter_bindings WHERE adapter_instance_id=? AND enabled=1", (owner,)):
            validate(_row_to_binding(row), cfg.playback)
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
        mode = SonosConfig.model_validate_json(row["config"]).playback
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


async def diagnostics(db, owner, instance):
    """Admin only. A stopped or read-only instance can still own an unfinished effect."""
    from .storage import pending_effect

    result = instance.diagnostics() if instance else None
    if instance and instance.admitting and not instance.blocked:
        return result
    player = instance._cfg.player_id if instance and instance.blocked else None
    effect = await pending_effect(db, owner, player)
    if effect:
        return {**(result or {"reason": "disabled"}), "pending": True, "pending_effect": effect}
    return result
