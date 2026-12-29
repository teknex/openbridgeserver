"""One local Sonos player per OBS instance, with one poller across its SOURCE bindings."""

from __future__ import annotations

import asyncio
import logging
import xml.etree.ElementTree as ET
from ipaddress import IPv4Address
from typing import Any, Literal
from urllib.parse import urlsplit

import aiohttp
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from soco import SoCo
from sonos_websocket import SonosWebsocket

from obs.adapters.base import AdapterBase
from obs.adapters.registry import register
from obs.core.event_bus import DataValueEvent, EventOrigin, endpoint_address
from obs.core.formula import apply_formula
from obs.core.transformation import apply_value_map
from obs.models.binding import AdapterBinding

logger = logging.getLogger(__name__)
_TIMEOUT = 2


class SonosConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    host: IPv4Address
    player_id: str = Field(pattern=r"^RINCON_[0-9A-F]+$")
    household_id: str = ""
    poll_interval: int = Field(default=30, ge=5, le=3600)


class SonosBindingConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    metric: Literal["available", "transport", "volume", "mute", "group_members", "audio_clip"]


class PlayerMismatch(Exception):
    """The configured address no longer belongs to the expected player."""


def _verified_group(player: SoCo, player_id: str) -> ET.Element:
    """Match the address in fresh topology because SoCo caches uid by IP."""
    topology = player.zoneGroupTopology.GetZoneGroupState([], timeout=_TIMEOUT)["ZoneGroupState"]
    groups = ET.fromstring(topology).iter("ZoneGroup")
    matches = [
        (member.attrib["UUID"], group)
        for group in groups
        for member in group.iter()
        if member.tag in ("ZoneGroupMember", "Satellite") and urlsplit(member.get("Location", "")).hostname == player.ip_address
    ]
    if len(matches) != 1 or matches[0][0] != player_id:
        raise PlayerMismatch
    return matches[0][1]


def _read_state(config: SonosConfig) -> dict[str, Any]:
    """Bracket the independent state reads with identity checks in case the IP changes hands."""
    player = SoCo(str(config.host))
    _verified_group(player, config.player_id)
    transport = player.avTransport.GetTransportInfo([("InstanceID", 0)], timeout=_TIMEOUT)["CurrentTransportState"]
    master = [("InstanceID", 0), ("Channel", "Master")]
    volume = int(player.renderingControl.GetVolume(master, timeout=_TIMEOUT)["CurrentVolume"])
    mute = player.renderingControl.GetMute(master, timeout=_TIMEOUT)["CurrentMute"]
    group = _verified_group(player, config.player_id)
    members = sorted(member.attrib["UUID"] for member in group.iter() if member.tag in ("ZoneGroupMember", "Satellite"))
    if not transport or not 0 <= volume <= 100 or mute not in ("0", "1"):
        raise ValueError("Invalid player state")
    return {"available": True, "transport": transport, "volume": volume, "mute": mute == "1", "group_members": ",".join(members)}


async def _audio_clip(config: SonosConfig) -> str:
    """Only an explicit capabilities list from the pinned player can rule out AudioClip."""
    async with aiohttp.ClientSession() as session:
        client = SonosWebsocket(str(config.host), household_id=config.household_id or None, session=session, timeout=_TIMEOUT)
        try:
            async with asyncio.timeout(2 * _TIMEOUT):
                header, data = await client.get_groups()
        finally:
            async with asyncio.timeout(_TIMEOUT):
                await client.close()
    if header.get("success") is True:
        for player in data["players"]:
            if player["id"] == config.player_id and player["websocketUrl"] == client.uri:
                capabilities = player.get("capabilities")
                if isinstance(capabilities, list) and all(isinstance(item, str) for item in capabilities):
                    return "supported" if "AUDIO_CLIP" in capabilities else "unsupported"
    return "unknown"


@register
class SonosAdapter(AdapterBase):
    adapter_type = "SONOS"
    config_schema = SonosConfig
    binding_config_schema = SonosBindingConfig
    writes_values = False
    test_failure_status_codes = ("sonosPlayerMismatch", "sonosReadFailed")

    def __init__(self, event_bus: Any, config: dict | None = None, **kwargs) -> None:
        super().__init__(event_bus, config, **kwargs)
        self._cfg = SonosConfig.model_validate(self._config)
        self._task: asyncio.Task | None = None
        self._refresh = asyncio.Event()
        self._state: dict[str, Any] = {}
        self._sent: dict = {}

    @staticmethod
    def validate_binding_direction(binding_config: SonosBindingConfig, direction: str) -> None:
        if direction != "SOURCE":
            raise ValueError("SONOS requires SOURCE")

    async def connect(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name=f"sonos-{self._instance_id}")

    async def disconnect(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
            self._state.clear()
            self._sent.clear()
            await self._publish_status(False)

    async def _on_bindings_reloaded(self) -> None:
        # Imports can bypass the per-binding API validation.
        sources = []
        for binding in self._bindings:
            if not binding.enabled or binding.direction != "SOURCE":
                continue
            try:
                SonosBindingConfig.model_validate(binding.config)
            except ValidationError:
                logger.warning("Skipping invalid Sonos binding %s", binding.id)
                continue
            sources.append(binding)
        self._bindings = sources
        self._sent = {b.id: self._sent[b.id] for b in sources if b.id in self._sent}
        self._refresh.set()

    async def read(self, binding: AdapterBinding) -> Any:
        return self._state.get(binding.config["metric"])

    async def write(self, binding: AdapterBinding, value: Any) -> None:
        raise PermissionError("SONOS is read-only")

    async def _run(self) -> None:
        while True:
            self._refresh.clear()
            await self._poll()
            try:
                await asyncio.wait_for(self._refresh.wait(), timeout=self._cfg.poll_interval)
            except TimeoutError:
                pass

    async def _poll(self) -> None:
        # Cancelling to_thread does not stop a running request. Drain it before
        # disconnect returns so a restarted instance cannot overlap the old one.
        worker = asyncio.create_task(asyncio.to_thread(_read_state, self._cfg))
        code = None
        try:
            state = await asyncio.shield(worker)
        except asyncio.CancelledError:
            await asyncio.gather(worker, return_exceptions=True)
            raise
        except PlayerMismatch:
            code = "sonosPlayerMismatch"
        except Exception as exc:  # noqa: BLE001 - isolate client and malformed device responses at the polling boundary
            logger.debug("Sonos state read failed (%s)", type(exc).__name__)
            code = "sonosReadFailed"

        if code:
            state = {"available": False, "audio_clip": "unknown"}
        elif any(b.config["metric"] == "audio_clip" for b in self._bindings):
            try:
                state["audio_clip"] = await _audio_clip(self._cfg)
            except Exception as exc:  # noqa: BLE001 - a failed optional capability must never take down state polling
                logger.debug("Sonos capability read failed (%s)", type(exc).__name__)
                state["audio_clip"] = "unknown"

        self._state = state
        if self.connected != state["available"] or code != self.last_detail_code:
            await self._publish_status(state["available"], severity="error" if code else "ok", code=code)
        for binding in self._bindings:
            if self._refresh.is_set():
                break  # reload during a read or publish: use the new bindings next pass
            await self._publish_metric(binding)

    async def _publish_metric(self, binding: AdapterBinding) -> None:
        metric = binding.config["metric"]
        value = self._state.get(metric)
        quality = "good"
        if value is None:
            quality = "bad"
        elif metric == "audio_clip" and value == "unknown":
            quality = "uncertain"
        else:
            if binding.value_formula:
                value = apply_formula(binding.value_formula, value)
            value = apply_value_map(value, binding.value_map)

        sample = (binding.datapoint_id, metric, value, quality)
        if self._sent.get(binding.id) == sample:
            return
        self._sent[binding.id] = sample
        await self._bus.publish(
            DataValueEvent(
                datapoint_id=binding.datapoint_id,
                binding_id=binding.id,
                value=value,
                quality=quality,
                source_adapter=self.adapter_type,
                origin=EventOrigin(kind="sonos_player", address=endpoint_address(self._cfg.player_id, metric)),
                suppress_write_propagation=quality != "good",
                suppress_action_triggers=quality != "good",
            )
        )
