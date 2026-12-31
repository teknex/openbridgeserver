"""Catalogue playback against simulated AudioClip status and command frames."""

import asyncio
import importlib.util
import sys

import pytest
from sonos_websocket import exception

from obs.adapters import registry
from obs.adapters.sonos import adapter, contract
from obs.adapters.sonos.adapter import SonosConfig
from obs.core.event_bus import EventBus
from obs.core.system_datapoints import SYSTEM_DATAPOINT_IDS
from tests.adapters.test_sonos_audio import catalogue_rig  # noqa: F401
from tests.sonos_player import CONFIG, OTHER, snapshot, synthetic_player, until  # noqa: F401


@pytest.mark.parametrize("missing, reason", [("soco", "soco"), ("sonos_websocket", "websocket")])
def test_registration_without_optional_client(monkeypatch, missing, reason):
    # Re-execute only the adapter in an isolated registry, leaving other imports intact.
    monkeypatch.setattr(registry, "_adapters", {})
    monkeypatch.setitem(sys.modules, missing, None)
    module = importlib.util.module_from_spec(adapter.__spec__)
    adapter.__spec__.loader.exec_module(module)

    instance = registry.get_class("SONOS")(EventBus(), CONFIG | {"playback": "native"})
    assert instance.reason() == reason
    assert not instance.readiness()["ready"]
    if missing == "sonos_websocket":
        assert instance.readiness()["mode"] == "read"


def test_read_only_client(monkeypatch):
    monkeypatch.delattr(exception, "SonosCommandOutcomeUnknown", raising=False)
    assert SonosConfig(**CONFIG).playback == "read"
    assert not adapter.playback_available()


@pytest.mark.parametrize("early", [True, False])
async def test_early_frames_and_owned_cancel(rig, early):
    r = rig
    r.player.household = None
    r.player.control_id = "Sonos_test"
    r.device.initial_first = early
    if early:
        r.device.before_load, r.device.after_load = r.device.after_load, ()
        r.device.before_cancel, r.device.after_cancel = r.device.after_cancel, ()
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    await asyncio.gather(r.cancel(1), r.cancel(1))
    await until(lambda: not r.adapter.audio.tasks)
    assert [s["phase"] for s in r.saved if s["op"] == "play"] == ["received", "accepted", "active", "cancel_accepted", "dismissed"]
    assert [c["command"] for c, _ in r.player.clips] == ["subscribe", "loadAudioClip", "cancelAudioClip"]
    assert r.player.clips[-1][1] == {"id": "owned"}


@pytest.mark.parametrize(
    "change",
    [
        {"mute": 1},
        {"coordinator": OTHER},
        {"peer": True},
        {"uid": OTHER},
        {"replace_on": "GetMute"},
        {"capabilities": []},
        {"capabilities": None},
        {"websocket_id": OTHER},
        {"household": None},
        {"mute": 2},
    ],
)
async def test_fresh_preflight(rig, player, change):
    rig.adapter._household = ""  # Exercise discovery without the first poll's cached ID.
    vars(player).update(change)
    await rig.send(rig.request())
    await until(lambda: not rig.adapter.audio.tasks)
    assert rig.saved[-1]["phase"] == "skipped" and not player.clips


@pytest.mark.parametrize(
    "change",
    [
        {"initial": None},
        {"initial": snapshot(("foreign", "ACTIVE"))},
        {"initial": snapshot(("owned", "PENDING"))},
        {"initial": snapshot((None, "DONE"))},
        {"initial": snapshot(("x", None))},
        {"initial": snapshot(*[("x", "DONE")] * 129)},
        {"initial": "close", "initial_first": False},
        {"subscribe": [{"success": False}, {}]},
        {"subscribe": [{"success": True, "response": "subscribe", "playerId": OTHER}, {}]},
    ],
)
async def test_unsafe_subscription(rig, player, change):
    vars(rig.device).update(change)
    await rig.send(rig.request())
    await until(lambda: not rig.adapter.audio.tasks)
    assert rig.saved[-1]["phase"] == "skipped" and "subscribe" in player.calls and not rig.loads


@pytest.mark.parametrize("terminal, result", [("DONE", "done_without_active"), ("ERROR", "failed"), ("INTERRUPTED", "interrupted")])
async def test_terminal_without_active_and_foreign_events(rig, player, terminal, result):
    device = rig.device
    device.before_load = (
        snapshot(("owned", "ACTIVE"), playerId=OTHER),
        snapshot(("owned", "DONE"), householdId="foreign"),
        snapshot(("old", "ACTIVE"), ("owned", terminal)),
    )
    await rig.send(rig.request())
    await until(lambda: not rig.adapter.audio.tasks)
    assert rig.saved[-1]["phase"] == result
    await rig.cancel(1)
    assert rig.saved[-1]["phase"] == result and rig.saved[-1]["op"] == "cancel"
    assert "cancelAudioClip" not in player.calls


@pytest.mark.parametrize(
    "reply, result",
    [
        (None, "load_unknown"),
        ("close", "load_unknown"),
        ([{"success": True}, {"id": " "}], "load_unknown"),
        ([{"success": True}, {"id": 123}], "load_unknown"),
        ([{"success": True}, {"id": "old"}], "load_unknown"),
        ([{"success": False}, {}], "rejected"),
    ],
)
async def test_lost_or_bad_reply_then_recover(rig, player, monkeypatch, reply, result):
    r = rig
    monkeypatch.setattr(adapter, "_TIMEOUT", 0.25)
    r.device.load = reply
    r.device.after_load = ()
    event = r.request()
    await r.send(event)
    await until(lambda: not r.adapter.audio.tasks)
    old = r.device.socket
    await r.send(event)
    await r.cancel(1)
    assert old.closed and (r.saved[-1]["reason"] or r.saved[-1]["phase"]) == result
    if result == "load_unknown":
        assert r.adapter.blocked
        await r.send(r.request(2))
        await r.adapter.recover(r.adapter.confirmation)
    r.device.load = [{"success": True}, {"id": "next"}]
    r.device.after_load = (snapshot(("next", "ACTIVE")),)
    await r.send(r.request(3))
    await until(lambda: r.saved[-1]["phase"] == "active")
    assert old is not r.device.socket
    with pytest.raises(ConnectionError):
        await old.send_json([{"success": True}, {"id": "late"}])
    await r.cancel(1)
    r.device.after_cancel = (snapshot(("next", "DISMISSED")),)
    await r.cancel(3)
    await until(lambda: not r.adapter.audio.tasks)
    assert r.saved[-1]["phase"] == "dismissed" and player.clips[-1][1] == {"id": "next"}
    assert player.calls.count("loadAudioClip") == 2 and player.calls.count("cancelAudioClip") == 1


@pytest.mark.parametrize(
    "reply, after, expected",
    [
        (None, (), ["cancel_unknown"]),
        (None, (snapshot(("owned", "DISMISSED")),), ["cancel_unknown", "dismissed"]),
        ("close", (), ["cancel_unknown"]),
        ([{"success": False}, {}], (snapshot(("owned", "DONE")),), ["cancel_rejected", "done"]),
        ([{"success": True}, {}], (), ["cancel_accepted", "status_unknown"]),
    ],
)
async def test_cancel_outcome(rig, player, monkeypatch, reply, after, expected):
    monkeypatch.setattr(adapter, "_TIMEOUT", 0.2)
    rig.device.cancel, rig.device.after_cancel = reply, after
    await rig.send(rig.request())
    await until(lambda: rig.saved[-1]["phase"] == "active")
    await rig.cancel(1)
    await until(lambda: not rig.adapter.audio.tasks)
    results = [s["reason"] or s["phase"] for s in rig.saved if s["op"] == "play"][3:]
    assert results == expected
    assert player.calls.count("cancelAudioClip") == player.calls.count("loadAudioClip") == 1


async def test_native_command_cannot_be_reused_for_another_playback_mode(rig):
    command = rig.bindings["audio_request"]
    assert contract.validate(command, "native") == "audio_request"
    with pytest.raises(ValueError, match="Incompatible Sonos mode"):
        contract.validate(command, "ordinary")


async def test_system_binding_and_duplicate_commands_are_inert(rig):
    r = rig
    binding = r.bindings["audio_request"]
    for invalid in (binding.model_copy(update={"datapoint_id": next(iter(SYSTEM_DATAPOINT_IDS))}), binding):
        await r.adapter.reload_bindings([invalid, binding])
        with pytest.raises(PermissionError):
            await r.send(r.request())
    assert not r.player.clips


async def test_terminal_before_identifier_prevents_cancel(rig):
    r = rig
    r.device.load = None
    r.device.after_load = (snapshot(("owned", "ACTIVE"), ("owned", "DONE")),)
    await r.send(r.request())
    await until(lambda: r.loads)
    await r.cancel(1)
    await r.device.socket.send_json([{"success": True}, {"id": "owned"}])
    await until(lambda: not r.adapter.audio.tasks)
    assert r.saved[-1]["phase"] == "done" and "cancelAudioClip" not in r.player.calls


async def test_ambiguous_second_load_never_uses_previous_id(rig, monkeypatch):
    r = rig
    r.device.after_load = (snapshot(("owned", "DONE")),)
    await r.send(r.request())
    await until(lambda: not r.adapter.audio.tasks)
    monkeypatch.setattr(adapter, "_TIMEOUT", 0.25)
    r.device.load = None
    r.device.after_load = (snapshot(("owned", "ACTIVE")),)
    await r.send(r.request(2))
    await until(lambda: len(r.loads) == 2)
    await r.cancel(2)
    await until(lambda: not r.adapter.audio.tasks)
    assert r.saved[-1]["reason"] == "load_unknown" and "cancelAudioClip" not in r.player.calls


async def test_contradictory_load_cannot_grant_ownership(rig):
    r = rig
    r.device.load = [{"success": True, "response": "cancelAudioClip"}, {"id": "foreign"}]
    r.device.after_load = (snapshot(("foreign", "ACTIVE")),)
    await r.send(r.request())
    await until(lambda: r.adapter.blocked)
    await r.cancel(1)
    assert r.saved[-1]["reason"] == "load_unknown" and "cancelAudioClip" not in r.player.calls


@pytest.mark.parametrize("success", [True, False])
async def test_contradictory_cancel_keeps_matching_event(rig, success):
    r = rig
    r.device.cancel = [{"success": success, "response": "loadAudioClip"}, {}]
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    await r.cancel(1)
    await until(lambda: not r.adapter.audio.tasks)
    assert [s["phase"] for s in r.saved if s["op"] == "play"][-2:] == ["cancel_unknown", "dismissed"]
    assert r.player.calls.count("cancelAudioClip") == 1


@pytest.mark.parametrize("target", ["owned", "foreign"])
async def test_cancel_at_status_deadline(rig, target):
    r = rig
    r.device.cancel = None
    r.device.before_cancel = (snapshot((target, "DISMISSED")),)
    r.device.after_cancel = ()
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    r.adapter.audio.active.request.cancel_by = asyncio.get_running_loop().time() + 0.25
    await r.cancel(1)
    await until(lambda: not r.adapter.audio.tasks)
    assert r.saved[-1]["phase"] == ("dismissed" if target == "owned" else "unknown")
    assert r.player.calls.count("cancelAudioClip") == 1


async def test_stop_during_discovery_contention(rig, monkeypatch):
    waiting = asyncio.Event()
    lock = rig.adapter._discovery
    acquire = lock.acquire

    async def observe():
        waiting.set()
        return await acquire()

    async with lock:
        monkeypatch.setattr(lock, "acquire", observe)
        await rig.send(rig.request())
        await until(waiting.is_set)
        await asyncio.wait_for(rig.adapter.disconnect(), 3.5)
    assert not rig.player.clips
    assert not await rig.db.fetchone("SELECT 1 FROM sonos_effects")


async def test_missing_completion_keeps_ownership_until_verified(rig):
    rig.device.after_load = (snapshot(("foreign", "DONE")),)
    await rig.send(rig.request())
    await until(lambda: rig.saved[-1]["phase"] == "accepted")
    async with asyncio.timeout(12):
        await rig.adapter.audio.active.stopped.wait()
        await until(lambda: rig.saved[-1]["phase"] == "unknown")
    assert rig.saved[-1]["reason"] == "status_unknown" and rig.adapter.blocked
    await rig.cancel(1)
    assert rig.saved[-1]["op"] == "cancel" and rig.saved[-1]["reason"] == "status_unknown"
    assert rig.player.calls.count("loadAudioClip") == 1 and "cancelAudioClip" not in rig.player.calls


async def test_read_only_ignores_bound_and_delayed_commands(rig):
    await rig.adapter.disconnect()
    reader = adapter.SonosAdapter(rig.bus, CONFIG)
    command = rig.bindings["audio_request"].model_copy(update={"adapter_instance_id": reader._instance_id})
    retired = command.model_copy(update={"config": {"metric": "clip_play"}, "enabled": False})
    await reader.reload_bindings([command, retired])
    await reader.connect()
    try:
        for binding, value in [(command, "42"), (retired, 42)]:
            with pytest.raises(PermissionError):
                await reader.write(binding, value)
        assert not reader.admitting and not rig.player.clips
    finally:
        await reader.disconnect()
