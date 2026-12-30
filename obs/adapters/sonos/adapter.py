"""One local Sonos player per OBS instance, with one poller across its SOURCE bindings."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
import xml.etree.ElementTree as ET
from contextlib import AsyncExitStack, asynccontextmanager
from ipaddress import IPv4Address
from time import monotonic
from typing import Any, Literal
from urllib.parse import urlsplit

import aiohttp
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, model_validator

try:
    from soco import SoCo
except Exception:  # noqa: BLE001 - optional dependencies must not prevent OBS startup
    SoCo = None
try:
    from sonos_websocket import SonosWebsocket, exception
except Exception:  # noqa: BLE001
    SonosWebsocket = exception = None

from obs.adapters.base import AdapterBase
from obs.adapters.registry import register
from obs.core.event_bus import DataValueEvent, EventOrigin, endpoint_address
from obs.core.formula import apply_formula
from obs.core.transformation import apply_value_map
from obs.db.database import get_db
from obs.models.binding import AdapterBinding

from . import storage
from .announcements import Announcements
from .clips import ClipRequest, StatusSocket
from .contract import METRICS, SonosBindingConfig, now, validate

logger = logging.getLogger(__name__)
_TIMEOUT = 2
_writers = {}


class SonosConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    host: IPv4Address
    player_id: str = Field(pattern=r"^RINCON_[0-9A-F]+$")
    household_id: str = ""
    poll_interval: int = Field(default=30, ge=5, le=3600)
    playback: Literal["read", "native"] = "read"
    volume_limit: int = Field(default=30, ge=1, le=100, strict=True)

    @property
    def mode(self):
        return "fixed" if self.clip_enabled else self.playback

    clip_enabled: bool = Field(default=False, strict=True)
    clip_url: str = ""
    clip_volume: int = Field(default=0, ge=0, le=100, strict=True)

    @model_validator(mode="after")
    def validate_clip(self):
        if self.clip_enabled and self.playback != "read":
            raise ValueError("Choose one playback mode")
        if self.mode != "read" and not hasattr(exception, "SonosCommandOutcomeUnknown"):
            raise ValueError("AudioClip requires a sonos-websocket client that never retries playback")
        if self.clip_enabled:
            url = HttpUrl(self.clip_url)
            if url.username or url.password or not self.clip_volume:
                raise ValueError("AudioClip requires a credential-free URL and explicit volume (1–100)")
        return self


class PlayerMismatch(Exception):
    """The configured address no longer belongs to the expected player."""


def _remaining(deadline):
    timeout = deadline - monotonic()
    if timeout <= 0:
        raise TimeoutError("Player read expired")
    return timeout


def _verified_group(player: SoCo, player_id: str, deadline: float) -> ET.Element:
    """Match the address in fresh topology because SoCo caches uid by IP."""
    topology = player.zoneGroupTopology.GetZoneGroupState([], timeout=_remaining(deadline))["ZoneGroupState"]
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
    deadline = monotonic() + _TIMEOUT
    player = SoCo(str(config.host))
    before = _verified_group(player, config.player_id, deadline)
    transport = player.avTransport.GetTransportInfo([("InstanceID", 0)], timeout=_remaining(deadline))["CurrentTransportState"]
    master = [("InstanceID", 0), ("Channel", "Master")]
    volume = int(player.renderingControl.GetVolume(master, timeout=_remaining(deadline))["CurrentVolume"])
    mute = player.renderingControl.GetMute(master, timeout=_remaining(deadline))["CurrentMute"]
    group = _verified_group(player, config.player_id, deadline)
    if ET.tostring(before) != ET.tostring(group):
        raise PlayerMismatch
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
        self.dependency = "" if SoCo else "soco"
        config = self._config
        if not hasattr(exception, "SonosCommandOutcomeUnknown") and (config.get("clip_enabled") or config.get("playback") == "native"):
            self.dependency = "websocket"
            config = {**config, "clip_enabled": False, "playback": "read"}
        self._cfg = SonosConfig.model_validate(config)
        self.owner = str(self._instance_id)
        self.audio = Announcements(self)
        self.last_poll = self.last_change = self.last_result = None
        self.blocked = False
        self.uncertain = False
        self.high_water = 0
        self.admitting = False
        self.confirmation = uuid.uuid4().hex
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
        expected = METRICS[binding_config.metric]["direction"]
        if direction != expected:
            raise ValueError(f"SONOS requires {expected}")

    @staticmethod
    def validate_binding_data_type(binding_config, data_type):
        expected = METRICS[binding_config.metric]["type"]
        if expected != data_type:
            raise ValueError(f"SONOS requires {expected}")

    def reason(self):
        if self.dependency:
            return self.dependency
        if not self._state.get("available"):
            return "unreachable"
        if self._cfg.mode == "read":
            return "disabled"
        if self.blocked or self.uncertain:
            return "recovery"
        if not self.admitting:
            return "bindings"
        if self.audio.active or self.audio.replacement or self._request:
            return "busy"
        if self._state["mute"]:
            return "muted"
        if self._state["group_members"] != self._cfg.player_id:
            return "grouped"
        if self._cfg.clip_enabled and "audio_clip" not in self._state:
            return "preflight"
        if self._state.get("audio_clip") != "supported":
            return "unsupported" if self._state.get("audio_clip") == "unsupported" else "unknown"
        return "ready"

    def readiness(self):
        reason = self.reason()
        active = self.audio.active
        return {
            "v": 1,
            "mode": self._cfg.mode,
            "session": self.audio.session,
            "ready": reason == "ready",
            "reason": reason,
            "pending": self.blocked,
            "active": list(active.key) if active else None,
        }

    def diagnostics(self):
        return {
            "reason": self.reason(),
            "pending": self.blocked,
            "uncertain": self.uncertain,
            "last_poll": self.last_poll,
            "last_change": self.last_change,
            "last_result": self.last_result,
            "high_water": self.high_water,
            "confirmation": self.confirmation,
        }

    async def ready(self):
        for b in self._bindings:
            if b.config["metric"] == "audio_ready":
                await self._publish_metric(b)

    def block(self):
        self.blocked = True
        self.confirmation = uuid.uuid4().hex

    async def publish_audio(self, result):
        self.last_result = result
        try:
            await storage.outcome(self.owner, result)
        except Exception:  # noqa: BLE001
            self.block()
        for b in self._bindings:
            if b.config["metric"] == "audio_status":
                await self._publish_metric(b, payload=json.dumps(result))

    async def recover(self, confirmation, bound):
        async with self._commands:
            if (
                not self.admitting
                or confirmation != self.confirmation
                or self.audio.active
                or self.audio.replacement
                or self._request
                or not (self.blocked or self.uncertain)
                or self.uncertain
                and (bound is None or bound < self.high_water)
            ):
                raise ValueError("Stale confirmation or incomplete sender history")
            self.admitting = False
        try:
            state = await self._read()
            if state["mute"] or state["group_members"] != self._cfg.player_id:
                raise ValueError("Ineligible player")
            async with self._client() as (client, capability):
                if capability != "supported" or await ClipRequest.inspect_slot(client, self._cfg.player_id) is None:
                    raise ValueError("Unknown or occupied player")
            async with self._commands:
                if confirmation != self.confirmation or not self._task:
                    raise ValueError("Changed player")
                await storage.recover(self.owner, self._cfg.player_id, bound if self.uncertain else None)
                if self.uncertain:
                    self.high_water = bound
                self.blocked = self.uncertain = False
                self.audio = Announcements(self)
                self.confirmation = uuid.uuid4().hex
        finally:
            self.admitting = _writers.get(self._cfg.player_id) is self and self._task is not None
            self._refresh.set()

    async def activate(self):
        if self._cfg.mode == "read" or not any(b.direction == "DEST" for b in self._bindings):
            return
        state, pending, self.high_water = await storage.load(self.owner, self._cfg.player_id)
        self.uncertain = self._cfg.clip_enabled and bool(state.get("uncertain"))
        self.blocked = bool(pending)
        self.last_result = json.loads(state.get("result") or "null")
        if await storage.valid_topology(self.owner, self._bindings):
            self.admitting = _writers.setdefault(self._cfg.player_id, self) is self

    async def connect(self) -> None:
        if self._task is None:
            await self.activate()
            self._task = asyncio.create_task(self._run(), name=f"sonos-{self._instance_id}")

    def begin_shutdown(self):
        """Signal all owned clips before the registry starts waiting for disconnects."""
        self.admitting = False
        self.audio.inhibit()
        if self._request:
            self._request.cancel.set()

    async def quiesce(self):
        async with self._commands:
            self.admitting = False
            self.confirmation = uuid.uuid4().hex
        await self.audio.stop()
        await self._stop_clip()
        self.audio = Announcements(self)
        if _writers.get(self._cfg.player_id) is self:
            del _writers[self._cfg.player_id]

    async def disconnect(self) -> None:
        if self._task is not None:
            poller, self._task = self._task, None
            poller.cancel()
            await self.quiesce()
            await asyncio.gather(poller, return_exceptions=True)
            self._clip_status = None
            self._state.clear()
            self._sent.clear()
            await self._publish_status(False)

    async def reload_bindings(self, bindings):
        await self.quiesce()
        valid = []
        commands = set()
        unsafe = False
        for binding in bindings:
            if not binding.enabled:
                continue
            try:
                key = validate(binding, self._cfg.mode)
                if binding.direction == "DEST":
                    if binding.adapter_instance_id != self._instance_id or key in commands or binding.datapoint_id in commands:
                        raise ValueError("Competing command")
                    commands.update((key, binding.datapoint_id))
                valid.append(binding)
            except ValueError:
                unsafe = True
                logger.warning("Skipping invalid Sonos binding %s", binding.id)
        self._bindings = [b for b in valid if not unsafe or b.direction == "SOURCE"]
        self._sent = {b.id: self._sent[b.id] for b in self._bindings if b.id in self._sent}
        if self._task:
            await self.activate()
        self._refresh.set()

    async def read(self, binding):
        metric = binding.config["metric"]
        if metric == "clip_status":
            return self._clip_status
        if metric == "audio_ready":
            return json.dumps(self.readiness())
        if metric == "audio_status":
            return json.dumps(self.last_result) if self.last_result else None
        return self._state.get(metric)

    async def write(self, binding, value):
        metric = binding.config["metric"]
        if (
            not self.admitting
            or not self._task
            or binding.direction != "DEST"
            or binding.adapter_instance_id != self._instance_id
            or binding not in self._bindings
            or METRICS[metric]["mode"] != self._cfg.mode
        ):
            raise PermissionError("Sonos command disabled")
        if self._cfg.playback == "native":
            await self.audio.submit(binding, value)
            return
        async with self._commands:
            if not self.admitting or self.uncertain:
                return
            if type(value) is not int or not 0 < value < 2**53:
                raise ValueError("Expected a positive integer request number")
            if self.blocked and metric != "clip_cancel":
                return
            if metric == "clip_cancel" and self._request and self._request.number == value:
                self._request.cancel.set()
                return
            try:
                if not await self._claim_play(value, cancel=metric == "clip_cancel"):
                    return
            except Exception:
                self.block()
                self.uncertain = True
                raise
            self.high_water = value
            # The previous task may still be notifying a terminal-status
            # subscriber that is submitting this very request.
            if self._request is None:
                self._request = ClipRequest(value, self._publish_clip)
                self._request.binding = binding.id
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
            if playback and self._request:
                self._request.cancel.set()
                if not self._request.sent:
                    playback.cancel()
        if playback and playback is not asyncio.current_task():
            _, pending = await asyncio.wait([playback], timeout=2.8)
            if pending:
                playback.cancel()
            await asyncio.gather(playback, return_exceptions=True)
            if self._playback is playback:
                self._request = None  # Also covers cancellation before the task started.

    async def _publish_clip(self, number: int, status: str) -> None:
        self._clip_status = f"{number}:{status}"
        self.last_result = {"number": number, "phase": status, "time": now().isoformat()}
        try:
            await storage.outcome(self.owner, self.last_result)
        except Exception:  # noqa: BLE001
            self.block()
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

                    async def prepare():
                        state = await self._read()
                        if not self.admitting or state["mute"] or state["group_members"] != self._cfg.player_id:
                            return "skipped"
                        try:
                            await storage.begin(self.owner, self._cfg.player_id, request.binding, request.number, None, None)
                        except Exception:  # noqa: BLE001 - even a failed commit could have reserved the player
                            self.block()
                            return "storage"
                        request.pending = True

                    async def record(phase, clip):
                        await storage.effect(self._cfg.player_id, self.owner, request.number, phase, clip)

                    request.before_load = prepare
                    request.record = record
                    result = await request.play(client, self._cfg.player_id, self._cfg.clip_url, self._cfg.clip_volume)
        except Exception as exc:  # noqa: BLE001 - isolate device failures without logging stream URLs
            logger.debug("Sonos clip request failed (%s)", type(exc).__name__)
        finally:
            result = result or request.failure
            if getattr(request, "pending", False):
                if result.endswith("_unknown"):
                    self.block()
                else:
                    try:
                        await storage.effect(self._cfg.player_id, self.owner, request.number, None)
                    except Exception:  # noqa: BLE001
                        self.block()
                        result = "storage"
            self._request = None
            await self._publish_clip(request.number, result)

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
                if self._cfg.mode != "read" and capability != "unknown":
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
        elif self._cfg.playback == "native" or any(b.config["metric"] == "audio_clip" for b in self._bindings):
            try:
                async with self._client() as (_, capability):
                    state["audio_clip"] = capability
            except Exception as exc:  # noqa: BLE001 - a failed optional capability must never take down state polling
                logger.debug("Sonos capability read failed (%s)", type(exc).__name__)
                state["audio_clip"] = "unknown"

        if not code:
            self.last_poll = now().isoformat()
        if state != self._state:
            self.last_change = now().isoformat()
        self._state = state
        if self.connected != state["available"] or code != self.last_detail_code:
            await self._publish_status(state["available"], severity="error" if code else "ok", code=code)
        for binding in self._bindings:
            if self._refresh.is_set():
                break  # reload during a read or publish: use the new bindings next pass
            if binding.direction == "SOURCE" and binding.config["metric"] not in ("clip_status", "audio_status"):
                await self._publish_metric(binding)

    async def _publish_metric(self, binding: AdapterBinding, *, payload=None) -> None:
        metric = binding.config["metric"]
        value = payload if payload is not None else await self.read(binding)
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
        if metric != "audio_status" and self._sent.get(binding.id) == sample:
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
                suppress_write_propagation=quality != "good" or METRICS[metric]["mode"] != "read",
                suppress_action_triggers=quality != "good",
            )
        )
