"""One local Sonos player per OBS instance, with one poller across its SOURCE bindings."""

from __future__ import annotations

import asyncio
import logging
import xml.etree.ElementTree as ET
from contextlib import AsyncExitStack, asynccontextmanager
from ipaddress import IPv4Address
from typing import Any, Literal
from urllib.parse import urlsplit

import aiohttp
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, model_validator
from soco import SoCo
from sonos_websocket import SonosWebsocket, exception

from obs.adapters.base import AdapterBase
from obs.adapters.registry import register
from obs.core.event_bus import DataValueEvent, EventOrigin, endpoint_address
from obs.core.formula import apply_formula
from obs.core.system_datapoints import is_system_datapoint
from obs.core.transformation import apply_value_map
from obs.db.database import get_db
from obs.models.binding import AdapterBinding

from .clips import ClipRequest, StatusSocket

logger = logging.getLogger(__name__)
_TIMEOUT = 2
_COMMANDS = {"clip_play", "clip_cancel"}


class SonosConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    host: IPv4Address
    player_id: str = Field(pattern=r"^RINCON_[0-9A-F]+$")
    household_id: str = ""
    poll_interval: int = Field(default=30, ge=5, le=3600)
    clip_enabled: bool = Field(default=False, strict=True)
    clip_url: str = ""
    clip_volume: int = Field(default=0, ge=0, le=100, strict=True)

    @model_validator(mode="after")
    def validate_clip(self):
        if self.clip_enabled:
            if not hasattr(exception, "SonosCommandOutcomeUnknown"):
                raise ValueError("AudioClip requires a sonos-websocket client that never retries playback")
            url = HttpUrl(self.clip_url)
            if url.username or url.password or not self.clip_volume:
                raise ValueError("AudioClip requires a credential-free URL and explicit volume (1–100)")
        return self


class SonosBindingConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    metric: Literal["available", "transport", "volume", "mute", "group_members", "audio_clip", "clip_play", "clip_cancel", "clip_status"]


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
    if members == [config.player_id] and group.get("Coordinator") != config.player_id:
        raise ValueError("Inconsistent solo group")
    if not transport or not 0 <= volume <= 100 or mute not in ("0", "1"):
        raise ValueError("Invalid player state")
    return {"available": True, "transport": transport, "volume": volume, "mute": mute == "1", "group_members": ",".join(members)}


async def _capability(client: SonosWebsocket, config: SonosConfig) -> str:
    """Only an explicit capabilities list from the pinned player can rule out AudioClip."""
    header, data = await client.get_groups()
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
    writes_values = False  # Never replay system datapoints as commands on connect.
    test_failure_status_codes = ("sonosPlayerMismatch", "sonosReadFailed")

    def __init__(self, event_bus: Any, config: dict | None = None, **kwargs) -> None:
        super().__init__(event_bus, config, **kwargs)
        self._cfg = SonosConfig.model_validate(self._config)
        self._task: asyncio.Task | None = None
        self._refresh = asyncio.Event()
        self._state: dict[str, Any] = {}
        self._sent: dict = {}
        self._household = self._cfg.household_id
        self._reads = asyncio.Lock()
        self._discovery = asyncio.Lock()
        self._commands = asyncio.Lock()
        self._request: ClipRequest | None = None
        self._playback: asyncio.Task | None = None
        self._clip_status: str | None = None

    @staticmethod
    def validate_binding_direction(binding_config: SonosBindingConfig, direction: str) -> None:
        expected = "DEST" if binding_config.metric in _COMMANDS else "SOURCE"
        if direction != expected:
            raise ValueError(f"SONOS requires {expected}")

    async def connect(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name=f"sonos-{self._instance_id}")

    async def disconnect(self) -> None:
        if self._task is not None:
            poller, self._task = self._task, None
            poller.cancel()
            await self._stop_clip()
            await asyncio.gather(poller, return_exceptions=True)
            self._clip_status = None
            self._state.clear()
            self._sent.clear()
            await self._publish_status(False)

    async def _on_bindings_reloaded(self) -> None:
        # Imports can bypass the per-binding API validation.
        valid = []
        for binding in self._bindings:
            if not binding.enabled:
                continue
            try:
                config = SonosBindingConfig.model_validate(binding.config)
                self.validate_binding_direction(config, binding.direction)
            except ValueError:
                logger.warning("Skipping invalid Sonos binding %s", binding.id)
                continue
            valid.append(binding)
        self._bindings = valid
        await self._stop_clip()
        self._sent = {b.id: self._sent[b.id] for b in valid if b.id in self._sent}
        self._refresh.set()

    async def read(self, binding: AdapterBinding) -> Any:
        if binding.config["metric"] == "clip_status":
            return self._clip_status
        return self._state.get(binding.config["metric"])

    async def write(self, binding: AdapterBinding, value: Any) -> None:
        async with self._commands:
            metric = binding.config["metric"]
            if (
                not self._cfg.clip_enabled
                or self._task is None
                or metric not in _COMMANDS
                or binding.adapter_instance_id != self._instance_id
                or binding.direction != "DEST"
                or is_system_datapoint(binding.datapoint_id)
                or not any(b.id == binding.id and b.datapoint_id == binding.datapoint_id and b.config == binding.config for b in self._bindings)
            ):
                raise PermissionError("Sonos command disabled")
            if type(value) is not int or not 0 < value < 2**53:
                raise ValueError("Expected a positive integer request number")
            if metric == "clip_cancel" and self._request and self._request.number == value:
                self._request.cancel.set()
                return
            if not await self._claim_play(value, cancel=metric == "clip_cancel"):
                return
            # The previous task may still be notifying a terminal-status
            # subscriber that is submitting this very request.
            if self._request is None:
                self._request = ClipRequest(value, self._publish_clip)
                self._playback = asyncio.create_task(self._play(self._request), name=f"sonos-clip-{self._instance_id}")
                return
        await self._publish_clip(value, "busy")

    async def _claim_play(self, number: int, *, cancel: bool) -> bool:
        """Remember early cancels without advancing the play sequence for unrelated requests."""
        db = get_db()
        last = f"sonos.last_request.{self._instance_id}"
        prefix = f"sonos.cancelled.{self._instance_id}."
        # Fixed width keeps the SQLite key range in numeric order up to 2**53 - 1.
        key = f"{prefix}{number:016d}"
        async with db.transaction():
            row = await db.fetchone("SELECT value FROM app_settings WHERE key = ?", (last,))
            if row and number <= int(row["value"]):
                return False
            if cancel:
                await db.execute("INSERT OR IGNORE INTO app_settings(key, value) VALUES (?, '1')", (key,))
                return False
            if await db.fetchone("SELECT 1 FROM app_settings WHERE key = ?", (key,)):
                return False
            # Commit before device I/O, even when busy. The play sequence now
            # rejects every lower number, so their individual records can go.
            await db.execute("INSERT OR REPLACE INTO app_settings(key, value) VALUES (?, ?)", (last, str(number)))
            await db.execute("DELETE FROM app_settings WHERE key BETWEEN ? AND ?", (prefix, key))
            return True

    async def _stop_clip(self) -> None:
        async with self._commands:
            playback = self._playback
            if playback:
                playback.cancel()
        if playback:
            await asyncio.gather(playback, return_exceptions=True)
            if self._playback is playback:
                self._request = None  # Also covers cancellation before the task started.

    async def _publish_clip(self, number: int, status: str) -> None:
        self._clip_status = f"{number}:{status}"
        for binding in self._bindings:
            if binding.config["metric"] == "clip_status":
                await self._publish_metric(binding)

    async def _play(self, request: ClipRequest) -> None:
        result = None
        try:
            state = await self._read()
            if state["mute"] or state["group_members"] != self._cfg.player_id:
                return
            async with self._client() as (client, capability):
                if capability == "supported":
                    result = await request.play(client, self._cfg.player_id, self._cfg.clip_url, self._cfg.clip_volume)
        except Exception as exc:  # noqa: BLE001 - isolate device failures without logging stream URLs
            logger.debug("Sonos clip request failed (%s)", type(exc).__name__)
        finally:
            self._request = None
            await self._publish_clip(request.number, result or request.failure)

    @asynccontextmanager
    async def _client(self):
        async with aiohttp.ClientSession(ws_response_class=StatusSocket) as session, AsyncExitStack() as cleanup:
            # Serialize cold discovery, then let polling continue during playback.
            async with self._discovery, asyncio.timeout(2 * _TIMEOUT):
                client = SonosWebsocket(
                    str(self._cfg.host), player_id=self._cfg.player_id, household_id=self._household or None, session=session, timeout=_TIMEOUT
                )

                async def close() -> None:
                    async with asyncio.timeout(_TIMEOUT):
                        await client.close()

                cleanup.push_async_callback(close)
                capability = await _capability(client, self._cfg)
                if self._cfg.clip_enabled and capability != "unknown":
                    self._household = await client.get_household_id()
            yield client, capability

    async def _run(self) -> None:
        while True:
            self._refresh.clear()
            await self._poll()
            try:
                await asyncio.wait_for(self._refresh.wait(), timeout=self._cfg.poll_interval)
            except TimeoutError:
                pass

    async def _read(self) -> dict[str, Any]:
        # SoCo shares a player object per IP. Serialize polling and preflight.
        async with self._reads:
            # Cancelling to_thread does not stop a running request. Drain it before
            # disconnect returns so a restarted instance cannot overlap the old one.
            worker = asyncio.create_task(asyncio.to_thread(_read_state, self._cfg))
            try:
                return await asyncio.shield(worker)
            except asyncio.CancelledError:
                await asyncio.gather(worker, return_exceptions=True)
                raise

    async def _poll(self) -> None:
        code = None
        try:
            state = await self._read()
        except PlayerMismatch:
            code = "sonosPlayerMismatch"
        except Exception as exc:  # noqa: BLE001 - isolate client and malformed device responses at the polling boundary
            logger.debug("Sonos state read failed (%s)", type(exc).__name__)
            code = "sonosReadFailed"

        if code:
            state = {"available": False, "audio_clip": "unknown"}
        elif any(b.config["metric"] == "audio_clip" for b in self._bindings):
            try:
                async with self._client() as (_, capability):
                    state["audio_clip"] = capability
            except Exception as exc:  # noqa: BLE001 - a failed optional capability must never take down state polling
                logger.debug("Sonos capability read failed (%s)", type(exc).__name__)
                state["audio_clip"] = "unknown"

        self._state = state
        if self.connected != state["available"] or code != self.last_detail_code:
            await self._publish_status(state["available"], severity="error" if code else "ok", code=code)
        for binding in self._bindings:
            if self._refresh.is_set():
                break  # reload during a read or publish: use the new bindings next pass
            if binding.direction == "SOURCE" and binding.config["metric"] != "clip_status":
                await self._publish_metric(binding)

    async def _publish_metric(self, binding: AdapterBinding) -> None:
        metric = binding.config["metric"]
        value = await self.read(binding)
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
                suppress_write_propagation=quality != "good" or metric == "clip_status",
                suppress_action_triggers=quality != "good",
            )
        )
