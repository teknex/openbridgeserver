"""Native AudioClip through OBS bindings and an isolated WebSocket player."""

import asyncio
import sqlite3
import uuid
from contextlib import closing

import pytest
import pytest_asyncio
from pydantic import ValidationError
from sonos_websocket import exception

from obs.adapters.sonos import adapter, clips
from obs.adapters.sonos.adapter import SonosAdapter, SonosConfig
from obs.core.event_bus import DataValueEvent, EventBus
from obs.core.system_datapoints import SYSTEM_DATAPOINT_IDS
from obs.db import database
from obs.db.backup import copy_for_backup, restore_copy
from obs.models.binding import AdapterBinding
from tests.sonos_player import CLIP_CONFIG, CONFIG, OTHER, AudioPlayer, snapshot, synthetic_player, until  # noqa: F401


def test_read_only_client(monkeypatch):
    monkeypatch.delattr(exception, "SonosCommandOutcomeUnknown", raising=False)
    assert not SonosConfig(**CONFIG).clip_enabled
    with pytest.raises(ValidationError, match="never retries"):
        SonosConfig(**CLIP_CONFIG)


@pytest.mark.parametrize("change", [{"clip_url": ""}, {"clip_url": "https://x:y@example.org"}, {"clip_volume": 0}, {"clip_volume": True}])
def test_invalid_clip(change, monkeypatch):
    monkeypatch.setattr(exception, "SonosCommandOutcomeUnknown", Exception, raising=False)
    with pytest.raises(ValidationError):
        SonosConfig(**(CLIP_CONFIG | change))


def bound(instance_id, name):
    return AdapterBinding(
        datapoint_id=uuid.uuid4(),
        adapter_instance_id=instance_id,
        adapter_type="SONOS",
        direction="DEST" if name in ("clip_play", "clip_cancel") else "SOURCE",
        config={"metric": name},
    )


async def test_disabled_even_with_command_binding(player):
    instance = SonosAdapter(EventBus(), CONFIG)
    play = bound(instance._instance_id, "clip_play")
    await instance.reload_bindings([play])
    await instance.connect()
    try:
        with pytest.raises(PermissionError):
            await instance.write(play, 1)
    finally:
        await instance.disconnect()


@pytest_asyncio.fixture(loop_scope="function")
async def rig(player, monkeypatch, tmp_path):
    if not hasattr(exception, "SonosCommandOutcomeUnknown"):
        pytest.skip("Playback requires a non-replaying sonos-websocket client")
    db = database.Database(str(tmp_path / "test.db"))
    await db.connect()
    monkeypatch.setattr(database, "_db", db)
    device = AudioPlayer(player)
    bus = EventBus()
    instance = SonosAdapter(bus, CLIP_CONFIG)
    bindings = [bound(instance._instance_id, name) for name in ("clip_play", "clip_cancel", "clip_status")]
    events = []

    async def capture(event):
        assert event.binding_id == bindings[2].id and event.suppress_write_propagation
        events.append(event.value)

    bus.subscribe(DataValueEvent, capture)
    await instance.reload_bindings(bindings)
    await instance.connect()
    try:
        await until(lambda: instance.connected)
        yield instance, *bindings[:2], device, events
    finally:
        await instance.disconnect()
        await db.disconnect()
        assert not player.sockets and not instance._request


async def finish(instance):
    await asyncio.wait_for(asyncio.shield(instance._playback), 3)


@pytest.mark.parametrize("early", [True, False])
async def test_cold_start_and_owned_cancel(rig, player, early):
    instance, play, cancel, device, events = rig
    player.household = None
    player.control_id = "Sonos_test"
    device.initial_first = early
    if early:
        device.before_load, device.after_load = device.after_load, ()
        device.before_cancel, device.after_cancel = device.after_cancel, ()
    await instance.write_with_context(play, 1, logical_value=1)
    await until(lambda: events == ["1:accepted", "1:active"])
    await instance.write(cancel, 9)
    await asyncio.gather(instance.write(cancel, 1), instance.write(cancel, 1))
    await finish(instance)
    assert events == ["1:accepted", "1:active", "1:cancel_accepted", "1:dismissed"]
    assert player.clips[-1][1] == {"id": "owned"}
    assert [c["command"] for c, _ in player.clips] == ["subscribe", "loadAudioClip", "cancelAudioClip"]
    await instance.write(cancel, 1)
    device.load = [{"success": True}, {"id": "new"}]
    device.after_load = (snapshot(("owned", "DONE"), ("new", "PENDING")), snapshot(("new", "ACTIVE"), ("new", "DONE")))
    await instance.write(play, 2)
    await finish(instance)
    assert events[-3:] == ["2:accepted", "2:active", "2:done"]
    assert player.calls.count("probe") == player.status_reads == 1
    assert player.calls.count("cancelAudioClip") == 1
    assert (player.volume, player.transport, player.mute) == (24, "PLAYING", 0)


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
    instance, play, _, _, events = rig
    vars(player).update(change)
    await instance.write(play, 1)
    await finish(instance)
    assert events == ["1:skipped"] and not player.clips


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
    instance, play, _, device, events = rig
    vars(device).update(change)
    await instance.write(play, 1)
    await finish(instance)
    assert events == ["1:skipped"] and player.calls[-1] == "subscribe"


@pytest.mark.parametrize("terminal, result", [("DONE", "done_without_active"), ("ERROR", "error"), ("INTERRUPTED", "interrupted")])
async def test_terminal_without_active_and_foreign_events(rig, player, terminal, result):
    instance, play, cancel, device, events = rig
    device.before_load = (
        snapshot(("owned", "ACTIVE"), playerId=OTHER),
        snapshot(("owned", "DONE"), householdId="foreign"),
        snapshot(("old", "ACTIVE"), ("owned", terminal)),
    )
    await instance.write(play, 1)
    await finish(instance)
    await instance.write(cancel, 1)
    assert events == ["1:accepted", f"1:{result}"]
    assert "cancelAudioClip" not in player.calls


async def test_cancel_during_load(rig, player):
    instance, play, cancel, device, events = rig
    device.load = None
    device.after_load = ()
    await instance.write(play, 1)
    await until(lambda: "loadAudioClip" in player.calls)
    await instance.write(cancel, 1)
    assert not events and "cancelAudioClip" not in player.calls
    await device.socket.send_json([{"success": True}, {"id": "owned"}])
    await finish(instance)
    assert events == ["1:accepted", "1:cancel_accepted", "1:dismissed"]
    assert player.clips[-1][1] == {"id": "owned"}


async def test_cancel_before_send(rig, player):
    instance, play, cancel, _, events = rig
    player.block = asyncio.Event()
    await instance.write(play, 1)
    await until(player.waiting.is_set)
    await instance.write(cancel, 1)
    player.block.set()
    await finish(instance)
    assert events == ["1:cancelled_before_load"] and "loadAudioClip" not in player.calls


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
    instance, play, cancel, device, events = rig
    monkeypatch.setattr(adapter, "_TIMEOUT", 0.25)
    device.load = reply
    device.after_load = ()
    await instance.write(play, 10)
    await finish(instance)
    old = device.socket
    assert old.closed and events == [f"10:{result}"]
    await instance.write(play, 10)
    await instance.write(cancel, 10)
    if result == "load_unknown":
        assert instance.blocked
        await instance.write(play, 11)
        assert player.calls.count("loadAudioClip") == 1
        await instance.recover(instance.confirmation, None)
    device.load = [{"success": True}, {"id": "next"}]
    device.after_load = (snapshot(("next", "ACTIVE")),)
    await instance.write(play, 11)
    await until(lambda: events[-1] == "11:active")
    assert old is not device.socket
    with pytest.raises(ConnectionError):
        await old.send_json([{"success": True}, {"id": "late"}])
    await instance.write(cancel, 10)
    device.after_cancel = (snapshot(("next", "DISMISSED")),)
    await instance.write(cancel, 11)
    await finish(instance)
    assert events[-1] == "11:dismissed"
    assert player.calls.count("loadAudioClip") == 2 and player.calls.count("cancelAudioClip") == 1
    assert player.clips[-1][1] == {"id": "next"}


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
    instance, play, cancel, device, events = rig
    monkeypatch.setattr(adapter, "_TIMEOUT", 0.2)
    monkeypatch.setattr(clips, "_STATUS_TIMEOUT", 0.4)
    device.cancel, device.after_cancel = reply, after
    await instance.write(play, 1)
    await until(lambda: events[-1:] == ["1:active"])
    await instance.write(cancel, 1)
    await finish(instance)
    assert events[2:] == [f"1:{status}" for status in expected]
    assert player.calls.count("cancelAudioClip") == player.calls.count("loadAudioClip") == 1


@pytest.mark.parametrize("after", [(), ("close",)])
async def test_missing_completion(rig, player, monkeypatch, after):
    instance, play, _, device, events = rig
    monkeypatch.setattr(clips, "_STATUS_TIMEOUT", 0.15)
    device.after_load = after
    await instance.write(play, 1)
    await finish(instance)
    assert events == ["1:accepted", "1:status_unknown"] and player.calls.count("loadAudioClip") == 1


async def test_overlap_reload_restart(rig, player):
    instance, play, cancel, device, events = rig
    for bad in (0, -1, True, 1.0, "owned", 2**53):
        with pytest.raises(ValueError):
            await instance.write(play, bad)
    for wrong in (bound(instance._instance_id, "clip_play"), play.model_copy(update={"adapter_instance_id": uuid.uuid4()})):
        with pytest.raises(PermissionError):
            await instance.write(wrong, 1)
    await asyncio.gather(instance.write(play, 1), instance.write(play, 1))
    await until(lambda: events[-1:] == ["1:active"])
    await instance.write(play, 2)
    assert events[-1] == "2:busy"
    task = instance._playback
    bindings = instance.get_bindings()
    await instance.reload_bindings(bindings)
    assert events[-1] == "1:dismissed" and task.done() and device.socket.closed
    await instance.write(cancel, 1)
    await instance.write(play, 2)
    await instance.disconnect()
    restarted = SonosAdapter(EventBus(), CLIP_CONFIG, instance_id=instance._instance_id)
    await restarted.reload_bindings(bindings)
    await restarted.connect()
    try:
        await restarted.write(play, 1)
        await restarted.write(play, 2)
        await restarted.write(cancel, 1)
        assert restarted._playback is None
        device.load = None
        await restarted.write(play, 3)
        await until(lambda: player.calls.count("loadAudioClip") == 2)
        task = restarted._playback
    finally:
        await restarted.disconnect()
    assert task.done() and device.socket.closed and player.calls.count("cancelAudioClip") == 1


async def test_stop_during_discovery_contention(rig, player, monkeypatch):
    instance, play, _, _, _ = rig
    waiting = asyncio.Event()
    acquire = instance._discovery.acquire

    async def observe():
        waiting.set()
        return await acquire()

    async with instance._discovery:
        monkeypatch.setattr(instance._discovery, "acquire", observe)
        await instance.write(play, 1)
        await until(waiting.is_set)
        await asyncio.wait_for(instance.disconnect(), 1)
    assert not player.clips


async def test_late_terminal_before_load_reply_prevents_cancel(rig, player):
    instance, play, cancel, device, events = rig
    device.load = None
    device.after_load = (snapshot(("owned", "ACTIVE"), ("owned", "DONE")),)
    await instance.write(play, 1)
    await until(lambda: "loadAudioClip" in player.calls)
    await instance.write(cancel, 1)
    await device.socket.send_json([{"success": True}, {"id": "owned"}])
    await finish(instance)
    assert events == ["1:accepted", "1:active", "1:done"]
    assert "cancelAudioClip" not in player.calls


async def test_no_command_from_imported_system_binding(rig, player):
    instance, play, _, _, _ = rig
    imported = play.model_copy(update={"datapoint_id": next(iter(SYSTEM_DATAPOINT_IDS))})
    await instance.reload_bindings([imported])
    with pytest.raises(PermissionError):
        await instance.write(imported, 1)
    assert not player.clips


async def test_cancel_during_ambiguous_second_load_never_uses_previous_id(rig, player, monkeypatch):
    instance, play, cancel, device, events = rig
    device.after_load = (snapshot(("owned", "ACTIVE"), ("owned", "DONE")),)
    await instance.write(play, 1)
    await finish(instance)
    assert events[-1] == "1:done"
    monkeypatch.setattr(adapter, "_TIMEOUT", 0.25)
    device.load = None
    device.after_load = (snapshot(("owned", "ACTIVE")),)
    await instance.write(play, 2)
    await until(lambda: player.calls.count("loadAudioClip") == 2)
    await instance.write(cancel, 2)
    await finish(instance)
    assert events[-1] == "2:load_unknown"
    assert player.calls.count("loadAudioClip") == 2 and "cancelAudioClip" not in player.calls


@pytest.mark.parametrize("restart", [False, True])
async def test_cancel_before_play_survives_restart(rig, player, restart):
    instance, play, cancel, device, events = rig
    device.after_load = (snapshot(("owned", "ACTIVE"), ("owned", "DONE")),)
    await instance.write(cancel, 42)
    if restart:
        bindings = instance.get_bindings()
        await instance.disconnect()
        db = database.get_db()
        await db.disconnect()
        await db.connect()
        instance = SonosAdapter(instance._bus, CLIP_CONFIG, instance_id=instance._instance_id)
        await instance.reload_bindings(bindings)
        await instance.connect()
    try:
        await instance.write(play, 42)
        if instance._playback:
            await finish(instance)
        assert player.calls.count("loadAudioClip") == 0
        assert not player.clips
        await instance.write(play, 43)
        await finish(instance)
        assert events[-3:] == ["43:accepted", "43:active", "43:done"]
        await instance.write(play, 42)
        assert player.calls.count("loadAudioClip") == 1
    finally:
        await instance.disconnect()


async def test_future_cancellations_are_exact_and_preserve_ownership(rig, player):
    instance, play, cancel, device, events = rig
    await instance.write(play, 1)
    await until(lambda: events[-1:] == ["1:active"])
    for number in (9, 3, 9):
        await instance.write(cancel, number)
    pending = "SELECT COUNT(*) FROM app_settings WHERE key LIKE 'sonos.cancelled.%'"
    assert (await database.get_db().fetchone(pending))[0] == 2
    await instance.write(play, 9)
    assert events[-1] == "1:active"
    await instance.write(cancel, 1)
    await finish(instance)
    assert events[-1] == "1:dismissed"
    assert player.clips[-1][1] == {"id": "owned"}
    device.after_load = (snapshot(("owned", "ACTIVE"), ("owned", "DONE")),)
    for number in (2, 3, 4, 9, 10):
        await instance.write(play, number)
        await finish(instance)
    assert [event for event in events if event.endswith(":done")] == ["2:done", "4:done", "10:done"]
    assert player.calls.count("loadAudioClip") == 4 and player.calls.count("cancelAudioClip") == 1
    assert (await database.get_db().fetchone(pending))[0] == 0


async def test_contradictory_load_cannot_grant_ownership(rig, player):
    instance, play, cancel, device, events = rig
    device.load = [{"success": True, "response": "cancelAudioClip"}, {"id": "foreign"}]
    device.after_load = (snapshot(("foreign", "ACTIVE")),)
    device.after_cancel = (snapshot(("foreign", "DISMISSED")),)
    await instance.write(play, 1)
    await until(lambda: events[-1:] in (["1:load_unknown"], ["1:active"]))
    await instance.write(cancel, 1)
    await finish(instance)
    assert player.calls.count("loadAudioClip") == 1 and "cancelAudioClip" not in player.calls
    assert events == ["1:load_unknown"]


@pytest.mark.parametrize("success", [True, False])
async def test_contradictory_cancel_keeps_matching_event(rig, player, success):
    instance, play, cancel, device, events = rig
    device.load = [{"success": True, "response": "loadAudioClip"}, {"id": "owned"}]
    device.cancel = [{"success": success, "response": "loadAudioClip"}, {}]
    await instance.write(play, 1)
    await until(lambda: events[-1:] == ["1:active"])
    await instance.write(cancel, 1)
    await finish(instance)
    assert events[2:] == ["1:cancel_unknown", "1:dismissed"]
    assert player.calls.count("cancelAudioClip") == 1


@pytest.mark.parametrize("target", ["owned", "foreign"])
async def test_cancel_at_status_deadline(rig, player, monkeypatch, target):
    instance, play, cancel, device, events = rig
    # The status deadline expires first, interrupting the client's reply wait.
    monkeypatch.setattr(clips, "_STATUS_TIMEOUT", 0.3)
    device.cancel = None
    device.before_cancel = (snapshot((target, "DISMISSED")),)
    device.after_cancel = ()
    await instance.write(play, 1)
    await until(lambda: events[-1:] == ["1:active"])
    await instance.write(cancel, 1)
    await finish(instance)
    assert events[2:] == (["1:cancel_unknown", "1:dismissed"] if target == "owned" else ["1:cancel_unknown"])
    assert player.calls.count("cancelAudioClip") == 1 and not player.sockets


@pytest.mark.parametrize("terminal", ["done", "status_unknown"])
async def test_terminal_subscriber_can_start_next_clip(rig, player, terminal):
    instance, play, cancel, device, events = rig
    if terminal == "done":
        device.after_load = (snapshot(("owned", "ACTIVE"), ("owned", "DONE")),)

    async def start_next(event):
        if event.value == f"1:{terminal}":
            device.load = [{"success": True}, {"id": "second"}]
            device.after_load = (snapshot(("second", "ACTIVE")),)
            device.after_cancel = (snapshot(("second", "DISMISSED")),)
            await instance.write(play, 2)

    instance._bus.subscribe(DataValueEvent, start_next)
    await instance.write(play, 1)
    if terminal == "done":
        await finish(instance)
    else:
        # Reload inhibits new submissions before requesting owned dismissal.
        await until(lambda: events[-1:] == ["1:active"])
        await instance.reload_bindings(instance.get_bindings())
        assert events[-1] == "1:dismissed" and player.calls.count("loadAudioClip") == 1
        return
    await until(lambda: events[-1:] in (["2:busy"], ["2:active"]))
    assert events == ["1:accepted", "1:active", f"1:{terminal}", "2:accepted", "2:active"]
    await instance.write(cancel, 2)
    await finish(instance)
    assert player.calls.count("loadAudioClip") == 2 and player.clips[-1][1] == {"id": "second"}
    assert events[-1] == "2:dismissed"


async def test_fixed_backup_restart_and_verified_recovery(rig, player, tmp_path):
    instance, play, cancel, device, _ = rig
    device.after_load = (snapshot(("owned", "DONE")),)
    db = database.get_db()
    await instance.write(play, 40)
    await finish(instance)
    path = tmp_path / "saved.db"
    with closing(sqlite3.connect(db._path)) as live, closing(sqlite3.connect(path)) as backup:
        copy_for_backup(live, backup)
        assert backup.execute("SELECT uncertain FROM sonos_state").fetchone() == (1,)
    await instance.write(play, 41)
    await finish(instance)
    await instance.write(cancel, 42)
    await instance.disconnect()
    await db.disconnect()
    await db.connect()
    await instance.connect()
    assert instance.high_water == 41 and not instance.uncertain
    await instance.write(play, 42)
    await instance.disconnect()
    await db.disconnect()
    with closing(sqlite3.connect(db._path)) as live, closing(sqlite3.connect(path)) as backup:
        restore_copy(backup, live)
    await db.connect()
    await instance.connect()
    assert instance.high_water == 40 and instance.uncertain
    await until(lambda: instance.connected)
    await instance.write(play, 41)
    for bound in (None, 39):
        with pytest.raises(ValueError):
            await instance.recover(instance.confirmation, bound)
    device.initial = snapshot(("other", "ACTIVE"))
    with pytest.raises(ValueError):
        await instance.recover(instance.confirmation, 42)
    device.initial = snapshot()
    old = instance.confirmation
    await instance.disconnect()
    await instance.connect()
    with pytest.raises(ValueError):
        await instance.recover(old, 42)
    await instance.recover(instance.confirmation, 42)
    for n in range(40, 43):
        await instance.write(play, n)
    assert player.calls.count("loadAudioClip") == 2 and "cancelAudioClip" not in player.calls
    await instance.write(play, 43)
    await finish(instance)
    assert player.calls.count("loadAudioClip") == 3
