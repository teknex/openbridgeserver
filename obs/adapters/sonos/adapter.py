"""One local Sonos player per OBS instance, with one poller across its SOURCE bindings."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
import xml.etree.ElementTree as ET
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, nullcontext
from ipaddress import IPv4Address
from time import monotonic
from typing import Any, Literal
from urllib.parse import urlsplit

import aiohttp
from pydantic import BaseModel, ConfigDict, Field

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


def playback_available() -> bool:
    """The playback client must distinguish lost replies and never retry a command."""
    return hasattr(exception, "SonosCommandOutcomeUnknown")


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


def _read_state(config: SonosConfig, *, eligibility_only=False) -> dict[str, Any]:
    """Bracket the independent state reads with identity checks in case the IP changes hands."""
    deadline = monotonic() + _TIMEOUT
    player = SoCo(str(config.host))
    before = _verified_group(player, config.player_id, deadline)
    master = [("InstanceID", 0), ("Channel", "Master")]
    state = {}
    if not eligibility_only:
        transport = player.avTransport.GetTransportInfo([("InstanceID", 0)], timeout=_remaining(deadline))["CurrentTransportState"]
        volume = int(player.renderingControl.GetVolume(master, timeout=_remaining(deadline))["CurrentVolume"])
        if not transport or not 0 <= volume <= 100:
            raise ValueError("Invalid player state")
        state.update(available=True, transport=transport, volume=volume)
    mute = player.renderingControl.GetMute(master, timeout=_remaining(deadline))["CurrentMute"]
    group = _verified_group(player, config.player_id, deadline)
    if ET.tostring(before) != ET.tostring(group):
        raise PlayerMismatch
    members = sorted(member.attrib["UUID"] for member in group.iter() if member.tag in ("ZoneGroupMember", "Satellite"))
    if members == [config.player_id] and group.get("Coordinator") != config.player_id:
        raise ValueError("Inconsistent solo group")
    if mute not in ("0", "1"):
        raise ValueError("Invalid player state")
    return state | {"mute": mute == "1", "group_members": ",".join(members)}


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
        if not playback_available() and config.get("playback") == "native":
            self.dependency = "websocket"
            config = {**config, "playback": "read"}
        self._cfg = SonosConfig.model_validate(config)
        self.owner = str(self._instance_id)
        self.audio = Announcements(self)
        self.last_poll = self.last_change = self.last_result = None
        self.blocked = False
        self.admitting = False
        self.confirmation = uuid.uuid4().hex
        self._task: asyncio.Task | None = None
        self._refresh = asyncio.Event()
        self.refresh_due = False
        self._checking_after_clip = False
        self._poll_read: asyncio.Task | None = None
        self._refusal: tuple[int, str] | None = None
        self._state: dict[str, Any] = {}
        self._sent: dict = {}
        self._household = self._cfg.household_id
        self._reads = asyncio.Lock()
        self._discovery = asyncio.Lock()
        self._commands = asyncio.Lock()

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

    @property
    def pending(self):
        active = self.audio.active
        return self.blocked or bool(active and active.overdue)

    def reason(self):
        if self.dependency:
            return self.dependency
        if not self._state.get("available"):
            return "unreachable"
        if self._cfg.playback == "read":
            return "disabled"
        if self.pending:
            return "recovery"
        if not self.admitting:
            return "bindings"
        if self.audio.full or self.audio.active or self.audio.replacement:
            return "busy"
        if self._refusal:
            return self._refusal[1]
        if self._checking_after_clip or self.refresh_due:
            return "busy"
        if self._state["mute"]:
            return "muted"
        if self._state["group_members"] != self._cfg.player_id:
            return "grouped"
        if self._state.get("audio_clip") != "supported":
            return "unsupported" if self._state.get("audio_clip") == "unsupported" else "unknown"
        return "ready"

    def readiness(self):
        reason = self.reason()
        active = self.audio.active
        return {
            "v": 1,
            "mode": self._cfg.playback,
            "session": self.audio.session,
            "ready": reason == "ready",
            "reason": reason,
            "pending": self.pending,
            "active": list(active.key) if active else None,
        }

    def diagnostics(self):
        return {
            "reason": self.reason(),
            "pending": self.pending,
            "last_poll": self.last_poll,
            "last_change": self.last_change,
            "last_result": self.last_result,
            "confirmation": self.confirmation if self.admitting else None,
        }

    def refresh_after_clip(self):
        # A terminal handler can rotate the session or start a takeover.
        # Keep the inhibition on the adapter and defer reads until idle.
        if self.refresh_due and not (self.audio.allocating or self.audio.active or self.audio.replacement):
            self.refresh_due = False
            self._checking_after_clip = True
            self._refresh.set()

    def refuse(self, number, reason):
        # Record evidence when observed, before cleanup or persistence can
        # delay the outcome. Even repeated refusals have distinct numbers.
        self._refusal = (number, "unknown" if reason == "unavailable" else reason.removeprefix("capability_"))
        return reason

    @contextmanager
    def player_check(self, number):
        # A command deadline cancels the check. Only a timeout raised by
        # the check itself is evidence against the last healthy poll.
        try:
            yield
        except TimeoutError:
            if number is not None:
                self.refuse(number, "unavailable")
            raise

    async def ready(self):
        for b in self._bindings:
            if b.config["metric"] == "audio_ready":
                await self._publish_metric(b)

    def block(self):
        self.blocked = True
        self.confirmation = uuid.uuid4().hex

    async def notify_audio(self, result):
        self.last_result = result
        for b in self._bindings:
            if b.config["metric"] == "audio_status":
                await self._publish_metric(b, payload=json.dumps(result))

    async def recover(self, confirmation):
        async with self._commands:
            if not self.admitting or confirmation != self.confirmation or self.audio.active or self.audio.replacement or not self.blocked:
                raise ValueError("Stale confirmation or unavailable player")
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
                await storage.recover(self.owner, self._cfg.player_id)
                self.blocked = False
                self.audio = Announcements(self)
                self.confirmation = uuid.uuid4().hex
        finally:
            self.admitting = _writers.get(self._cfg.player_id) is self and self._task is not None
            self._refresh.set()

    async def activate(self):
        if self._cfg.playback == "read" or not any(b.direction == "DEST" for b in self._bindings):
            return
        state, pending = await storage.load(self.owner, self._cfg.player_id)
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

    async def quiesce(self):
        self.begin_shutdown()
        async with self._commands:
            self.confirmation = uuid.uuid4().hex
        await self.audio.stop()
        self.audio = Announcements(self)
        # Draining can interrupt a terminal write before it schedules the poll.
        self.refresh_after_clip()
        if _writers.get(self._cfg.player_id) is self:
            del _writers[self._cfg.player_id]

    async def disconnect(self) -> None:
        if self._task is not None:
            poller, self._task = self._task, None
            poller.cancel()
            await self.quiesce()
            await asyncio.gather(poller, return_exceptions=True)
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
                key = validate(binding, self._cfg.playback)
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
            or METRICS[metric]["mode"] != self._cfg.playback
        ):
            raise PermissionError("Sonos command disabled")
        await self.audio.submit(binding, value)

    @asynccontextmanager
    async def _client(self, number=None):
        async with aiohttp.ClientSession(ws_response_class=StatusSocket) as session, AsyncExitStack() as cleanup:
            # A warm poll has its own socket and a known household.
            # Its capability query must not queue the next command behind it.
            independent = self._household and asyncio.current_task() is self._task
            async with nullcontext() if independent else self._discovery:
                client = SonosWebsocket(
                    str(self._cfg.host), player_id=self._cfg.player_id, household_id=self._household or None, session=session, timeout=_TIMEOUT
                )

                async def close() -> None:
                    async with asyncio.timeout(_TIMEOUT):
                        await client.close()

                cleanup.push_async_callback(close)
                with self.player_check(number):
                    async with asyncio.timeout(2 * _TIMEOUT):
                        capability = await _capability(client, self._cfg)
                        if self._cfg.playback != "read" and capability != "unknown":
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

    async def initial_state(self):
        # Join any still-running poll sample. The checks on both
        # sides of the loading reservation always take independent readings.
        read = self._poll_read
        if read is not None and not read.done():
            # A press timing out must not cancel the poll. A failure or
            # adverse sample may predate the press, so check it afresh.
            await asyncio.wait((read,))
            if read.exception() is None:
                state = read.result()
                if not state["mute"] and state["group_members"] == self._cfg.player_id:
                    return state
            # Recheck identity, grouping and mute. Transport and volume will
            # be read again on both sides of the loading reservation.
            return await self._read(eligibility_only=True)
        return await self._read()

    async def _read(self, *, eligibility_only=False) -> dict[str, Any]:
        # SoCo shares a player object per IP. Serialize polling and preflight.
        async with self._reads:
            # Cancelling to_thread does not stop a running request. Drain it before
            # disconnect returns so a restarted instance cannot overlap the old one.
            worker = asyncio.create_task(asyncio.to_thread(_read_state, self._cfg, eligibility_only=eligibility_only))
            if asyncio.current_task() is self._task:
                self._poll_read = worker
            try:
                return await asyncio.shield(worker)
            except asyncio.CancelledError:
                await asyncio.gather(worker, return_exceptions=True)
                raise
            finally:
                self._poll_read = None

    def _defer_refresh(self):
        # A press can arrive before a queued refresh or during its SOAP read.
        # Let the job run its own checks and resume the refresh once idle.
        if self._checking_after_clip and self.audio.active:
            self.refresh_due = True
            self._checking_after_clip = False
            return True
        return False

    async def _poll(self) -> None:
        if self._defer_refresh():
            return
        refusal = self._refusal
        code = None
        try:
            state = await self._read()
        except PlayerMismatch:
            code = "sonosPlayerMismatch"
        except Exception as exc:  # noqa: BLE001 - isolate client and malformed device responses at the polling boundary
            logger.debug("Sonos state read failed (%s)", type(exc).__name__)
            code = "sonosReadFailed"

        if self._refresh.is_set() or self._defer_refresh():
            return

        if code:
            state = {"available": False, "audio_clip": "unknown"}
        elif self._cfg.playback == "native" or any(b.config["metric"] == "audio_clip" for b in self._bindings):
            try:
                async with self._client() as (_, capability):
                    state["audio_clip"] = capability
            except Exception as exc:  # noqa: BLE001 - a failed optional capability must never take down state polling
                logger.debug("Sonos capability read failed (%s)", type(exc).__name__)
                state["audio_clip"] = "unknown"

        if self._refresh.is_set():
            return  # A reload or completion superseded this sample.
        # Publish the other readings normally. Only a poll started after
        # the latest adverse preflight can restore readiness.
        if self._refusal == refusal:
            self._refusal = None
        self._checking_after_clip = False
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
            if binding.direction == "SOURCE" and binding.config["metric"] != "audio_status":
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
