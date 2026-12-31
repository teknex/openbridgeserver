"""Catalogue requests through the real, non-replaying clients and SQLite."""

import asyncio
import json
import logging
import sqlite3
import uuid
from contextlib import closing
from datetime import timedelta
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest
import pytest_asyncio
from soco import SoCo
from sonos_websocket import exception

from obs import audio, config
from obs.adapters.sonos import announcements, storage
from obs.adapters.sonos.adapter import SonosAdapter
from obs.adapters.sonos.contract import METRICS, now, parse
from obs.core.event_bus import DataValueEvent, EventBus
from obs.db import database
from obs.db.backup import copy_for_backup
from obs.models.binding import AdapterBinding
from tests.sonos_player import CONFIG, HOST, AudioPlayer, Player, snapshot, synthetic_player, until  # noqa: F401


async def test_same_source_does_not_prove_ownership(player):
    transport = SoCo(HOST).avTransport
    args = [("InstanceID", 0)]
    url = "http://127.0.0.1/sample.mp3"

    async def select(marker):
        await asyncio.to_thread(transport.SetAVTransportURI, args + [("CurrentURI", url), ("CurrentURIMetaData", marker)], timeout=1)
        return await asyncio.to_thread(transport.GetMediaInfo, args, timeout=1)

    owned = await select("obs-test")
    assert owned["CurrentURIMetaData"] == "obs-test"
    manual = await select("")
    assert owned["CurrentURI"] == manual["CurrentURI"] and owned != manual
    player.strip_marker = True
    assert await select("obs-test") == manual
    player.strip_marker = False
    assert await select("obs-test") == owned  # manual controller copied both fields
    assert player.calls.count("SetAVTransportURI") == 4
    assert not {"Play", "Stop", "SetVolume"}.intersection(player.calls)


@pytest_asyncio.fixture(name="rig", loop_scope="function")
async def catalogue_rig(player, monkeypatch, tmp_path):
    if not hasattr(exception, "SonosCommandOutcomeUnknown"):
        pytest.skip("Use the pinned playback dependency")
    db = database.Database(str(tmp_path / "audio.db"))
    await db.connect()
    monkeypatch.setattr(database, "_db", db)
    monkeypatch.setattr(config.get_settings(), "audio", config.AudioSettings(base_url="http://127.0.0.1:8080", allowed_networks=["127.0.0.0/8"]))
    data = (b"\xff\xfb\x94\xc0" + bytes(380)) * 50
    async with db.transaction():
        media = (await audio.add(db, "Chime", data))["media_id"]
    bus = EventBus()
    adapter = SonosAdapter(bus, CONFIG | {"playback": "native"})
    saved = []
    readings = []
    bindings = {
        name: AdapterBinding(
            adapter_type="SONOS",
            adapter_instance_id=adapter._instance_id,
            datapoint_id=uuid.uuid4(),
            direction=spec["direction"],
            config={"metric": name},
        )
        for name, spec in METRICS.items()
        if spec["mode"] == "native"
    }

    async def capture(event):
        assert event.suppress_write_propagation and "token=" not in event.value
        (saved if event.binding_id == bindings["audio_status"].id else readings).append(json.loads(event.value))

    bus.subscribe(DataValueEvent, capture)
    device = AudioPlayer(player)
    loads = []

    async def fetch(options):
        assert audio.retrieve(urlsplit(options["streamUrl"]).query.removeprefix("token="), HOST) == data
        loads.append(options["volume"])

    device.recording = fetch
    await adapter.reload_bindings(list(bindings.values()))
    await adapter.connect()

    def request(n=1, episode="A", seconds=2, **extra):
        return {
            "v": 1,
            "session": adapter.audio.session,
            "episode": episode,
            "order": n,
            "media_id": media,
            "volume": 23,
            "priority": 1,
            "start_by": (now() + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z"),
        } | extra

    async def send(item):
        await adapter.write(bindings["audio_cancel" if "op" in item else "audio_request"], json.dumps(item))

    async def cancel(n=None, episode="A"):
        item = {"v": 1, "session": adapter.audio.session, "episode": episode, "op": "close" if n is None else "cancel"}
        if n is not None:
            item["order"] = n
        await send(item)

    try:
        await until(lambda: readings and readings[-1]["ready"])
        yield SimpleNamespace(**locals())
    finally:
        await adapter.disconnect()
        await db.disconnect()
        audio.clear_links()


async def test_ready_after_transient_clip_poll_and_next_dismissal(rig):
    r = rig
    first = r.request()
    await r.send(first)
    await until(lambda: r.saved[-1]["phase"] == "active")

    # A poll during playback cannot confirm capability. Restore it before DONE.
    previous = r.adapter.last_poll
    r.player.capabilities = None
    r.adapter._refresh.set()
    await until(lambda: r.adapter.last_poll != previous)
    r.player.capabilities = ["AUDIO_CLIP"]
    await r.device.socket.send_json(snapshot(("owned", "DONE")))
    await until(lambda: not r.adapter.audio.tasks)
    assert r.saved[-1]["phase"] == "done" and not await r.db.fetchone("SELECT 1 FROM sonos_effects")
    await until(lambda: r.readings[-1]["ready"])
    assert r.readings[-1]["session"] == first["session"] and r.readings[-1]["active"] is None

    await r.send(first)
    r.device.load = ({"success": True}, {"id": "next"})
    r.device.after_load = (snapshot(("next", "ACTIVE")),)
    r.device.after_cancel = (snapshot(("next", "DISMISSED")),)
    await r.send(r.request(2, volume=25))
    await until(lambda: r.saved[-1]["phase"] == "active")
    await r.cancel(2)
    await until(lambda: not r.adapter.audio.tasks and r.readings[-1]["ready"])
    assert r.saved[-1]["phase"] == "dismissed" and r.readings[-1]["session"] == first["session"]
    assert r.loads == [23, 25]
    assert [body for head, body in r.player.clips if head["command"] == "cancelAudioClip"] == [{"id": "next"}]


async def test_reload_interrupting_done_refreshes_the_new_session(rig, monkeypatch):
    r = rig
    play = r.request()
    await r.send(play)
    await until(lambda: r.saved[-1]["phase"] == "active")
    writing = asyncio.Event()
    outcome = storage.outcome

    async def hold_done(owner, result):
        if result["phase"] == "done":
            writing.set()
            await asyncio.Event().wait()  # Cancelled as the old session drains.
        await outcome(owner, result)

    monkeypatch.setattr(storage, "outcome", hold_done)
    await r.device.socket.send_json(snapshot(("owned", "DONE")))
    await until(writing.is_set)
    assert not await r.db.fetchone("SELECT 1 FROM sonos_effects")

    r.player.block = asyncio.Event()
    await r.adapter.reload_bindings(list(r.bindings.values()))
    await until(r.player.waiting.is_set)
    assert r.adapter.audio.session != play["session"] and r.adapter.reason() == "busy"
    r.player.block.set()
    await until(lambda: r.readings[-1]["session"] != play["session"])
    assert r.readings[-1]["ready"] and r.loads == [23]


async def test_close_on_done_keeps_new_session_inhibited_until_fresh_poll(rig):
    r = rig
    old = r.adapter.audio
    for order in range(1, 511):
        await r.cancel(order, "seed")
    play = r.request()
    await r.send(play)
    await until(lambda: r.saved[-1]["phase"] == "active")

    async def close_on_done(event):
        if event.binding_id == r.bindings["audio_status"].id and json.loads(event.value)["phase"] == "done":
            await r.cancel()  # Entry 512 rotates the session during terminal publication.

    r.bus.subscribe(DataValueEvent, close_on_done)
    r.player.mute = 1
    await r.device.socket.send_json(snapshot(("owned", "DONE")))
    await until(lambda: not old.tasks and r.readings[-1]["reason"] == "muted")
    assert old.full and r.readings[-1]["session"] != play["session"]
    assert not any(sample["ready"] for sample in r.readings[1:])

    r.player.mute = 0
    r.adapter._refresh.set()
    await until(lambda: r.readings[-1]["ready"])
    await r.send(play)
    assert r.saved[-1]["reason"] == "session" and r.loads == [23]
    assert "cancelAudioClip" not in r.player.calls


@pytest.mark.parametrize("mute_on_subscribe", [False, True])
async def test_second_press_during_completion_poll(rig, monkeypatch, mute_on_subscribe):
    r = rig
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    r.player.calls.clear()
    r.player.block = asyncio.Event()
    await r.device.socket.send_json(snapshot(("owned", "DONE")))
    await until(lambda: r.player.waiting.is_set() and not r.adapter.audio.tasks)
    assert r.saved[-1]["phase"] == "done" and not r.readings[-1]["ready"]

    resolve = audio.resolve

    async def resolve_second(*args):
        media = await resolve(*args)
        r.player.block.set()  # Resume the poll as the second request enters preflight.
        return media

    async def respond(ws, command, options):
        if command["command"] == "subscribe" and mute_on_subscribe:
            r.player.mute = 1
        await r.device.handle(ws, command, options)

    monkeypatch.setattr(audio, "resolve", resolve_second)
    r.player.clip_handler = respond
    r.device.load = ({"success": True}, {"id": "next"})
    r.device.after_load = (snapshot(("next", "ACTIVE")),)
    r.device.after_cancel = (snapshot(("next", "DISMISSED")),)
    await r.send(r.request(2, volume=25))
    await until(lambda: r.saved[-1]["phase"] in ("active", "skipped"))
    assert r.saved[-1]["order"] == 2
    if mute_on_subscribe:
        assert r.saved[-1]["reason"] == "muted" and r.loads == [23]
    else:
        assert r.saved[-1]["phase"] == "active" and r.loads == [23, 25]
    # One initial sample, followed by fresh checks before and after reservation.
    preflight = r.player.calls[: r.player.calls.index("subscribe")]
    assert preflight.count("GetMute") == preflight.count("getGroups") == 1
    if mute_on_subscribe:
        await until(lambda: r.readings[-1]["reason"] == "muted")
    else:
        assert r.player.calls.count("GetMute") == 3


@pytest.mark.parametrize("held", ["mute", "invalid", "capability"])
async def test_second_press_needs_fresh_eligibility_during_poll(rig, monkeypatch, held):
    from aiohttp import web

    r = rig
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    captured, release = asyncio.Event(), asyncio.Event()
    if held != "capability":
        r.player.mute = 1 if held == "mute" else 2
        prepare = web.Response.prepare
        resolve = audio.resolve

        async def hold_mute(response, request):
            if request.headers.get("SOAPACTION", "").endswith("#GetMute"):
                captured.set()
                await release.wait()
            return await prepare(response, request)

        async def resolve_second(*args):
            media = await resolve(*args)
            r.player.calls.clear()
            release.set()
            return media

        monkeypatch.setattr(web.Response, "prepare", hold_mute)
        monkeypatch.setattr(audio, "resolve", resolve_second)
    else:
        send = web.WebSocketResponse.send_json

        async def hold_groups(ws, data, **kwargs):
            if "players" in data[1] and not captured.is_set():
                captured.set()
                await release.wait()
            await send(ws, data, **kwargs)

        monkeypatch.setattr(web.WebSocketResponse, "send_json", hold_groups)

    r.player.calls.clear()
    r.device.load = ({"success": True}, {"id": "next"})
    r.device.after_load = (snapshot(("next", "ACTIVE"), ("next", "DONE")),)
    try:
        await r.device.socket.send_json(snapshot(("owned", "DONE")))
        await until(lambda: captured.is_set() and not r.adapter.audio.tasks)
        r.player.mute = 0
        await r.send(r.request(2, volume=25))
        async with asyncio.timeout(1):
            await until(lambda: not r.adapter.audio.tasks)
        assert r.saved[-1]["phase"] == "done" and r.loads == [23, 25]
        if held == "capability":
            assert r.player.calls.count("getGroups") == 2
        else:
            # Confirm current eligibility, then read full state on both
            # sides of reservation without repeating unrelated reads.
            before_load = r.player.calls[: r.player.calls.index("loadAudioClip")]
            assert before_load.count("GetVolume") == 2
            assert before_load.count("GetMute") == 3
    finally:
        release.set()
    await until(lambda: r.readings[-1]["ready"])


async def test_expiring_press_does_not_cancel_completion_poll(rig):
    r = rig
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    r.player.block = asyncio.Event()
    await r.device.socket.send_json(snapshot(("owned", "DONE")))
    await until(lambda: r.player.waiting.is_set() and not r.adapter.audio.tasks)

    second = r.request(2, seconds=0.25)
    await r.send(second)
    await until(lambda: not r.adapter.audio.tasks)
    assert r.saved[-1]["reason"] == "expired" and not r.readings[-1]["ready"]
    r.player.block.set()
    await until(lambda: r.readings[-1]["ready"])
    await r.send(second)
    assert r.saved[-1]["reason"] == "expired" and r.loads == [23]


@pytest.mark.parametrize("still_muted", [False, True])
async def test_poll_straddling_done_requires_a_fresh_sample(rig, monkeypatch, still_muted):
    r = rig
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    read = r.adapter._read
    sampled, release = asyncio.Event(), asyncio.Event()

    async def delayed_read():
        state = await read()
        sampled.set()
        await release.wait()
        return state

    monkeypatch.setattr(r.adapter, "_read", delayed_read)
    r.player.mute = 1
    r.adapter._refresh.set()
    await asyncio.wait_for(sampled.wait(), timeout=2)
    r.player.mute = int(still_muted)
    await r.device.socket.send_json(snapshot(("owned", "DONE")))
    await until(lambda: not r.adapter.audio.tasks)
    assert r.saved[-1]["phase"] == "done"
    assert not any(sample["ready"] for sample in r.readings[1:])
    sampled.clear()
    release.set()
    await asyncio.wait_for(sampled.wait(), timeout=2)
    if still_muted:
        await until(lambda: r.readings[-1]["reason"] == "muted")
        assert not any(sample["ready"] for sample in r.readings[1:])
        r.player.mute = 0
        r.adapter._refresh.set()
    await until(lambda: r.readings[-1]["ready"])
    assert r.adapter.reason() == "ready" and r.loads == [23]


async def test_cancel_before_delivery_only_blocks_target(rig):
    rig.device.after_load = (snapshot(("owned", "DONE")),)
    await rig.cancel(2)
    assert rig.saved[-1]["phase"] == "cancelled_before_load" and rig.saved[-1]["op"] == "cancel"
    first = rig.request(1)
    delayed = rig.request(2)
    for _ in range(2):
        await rig.send(delayed)
        assert rig.saved[-1]["reason"] == "cancelled" and rig.saved[-1]["number"] is None
    await rig.send(first)
    await until(lambda: not rig.adapter.audio.tasks)
    assert rig.saved[-1]["phase"] == "done_without_active"
    await rig.send(rig.request(3, volume=25))
    await until(lambda: not rig.adapter.audio.tasks)
    assert rig.saved[-1]["phase"] == "done_without_active" and rig.saved[-1]["number"] == 2
    assert rig.loads == [23, 25] and "cancelAudioClip" not in rig.player.calls

    warning = rig.request(1, "B")
    await rig.send(rig.request(2, "B", priority=10, volume=27))
    await until(lambda: not rig.adapter.audio.tasks)
    await rig.send(warning)
    assert rig.saved[-1]["reason"] == "superseded" and rig.loads == [23, 25, 27]


async def test_duplicate_early_close_and_supersession(rig):
    r = rig
    first = r.request()
    await r.send(first)
    await until(lambda: r.saved[-1]["phase"] == "active")
    await r.send(first)
    await r.send(first | {"volume": 19})
    assert r.saved[-1]["reason"] == "conflict"
    await r.cancel(2)
    second = r.request(2)
    await r.send(second)
    await r.send(second)
    assert r.saved[-1]["reason"] == "cancelled"
    assert r.loads == [23] and r.player.calls.count("cancelAudioClip") == 0
    await r.cancel(1)
    await until(lambda: r.saved[-1]["phase"] == "dismissed")
    r.device.after_load = (snapshot(("owned", "DONE")),)
    await r.send(r.request(3))
    await until(lambda: r.saved[-1]["phase"] == "done_without_active")
    await r.cancel()
    await r.send(r.request(4))
    assert r.saved[-1]["reason"] == "closed"
    await r.send(r.request(3, "B"))
    await until(lambda: r.saved[-1]["phase"] == "done_without_active")
    await r.cancel()
    await r.send(r.request(2, "B"))
    assert r.saved[-1]["reason"] == "superseded"
    assert r.loads == [23] * 3 and len(audio._grants) == 3
    assert (r.player.volume, r.player.mute, r.player.transport, r.player.source, r.player.queue) == (24, 0, "PLAYING", "queue", ("first", "second"))


@pytest.mark.parametrize(
    "change",
    [
        {"v": True},
        {"volume": True},
        {"volume": 0},
        {"volume": 10.0},
        {"priority": -1},
        {"order": 0},
        {"episode": ""},
        {"url": "http://example.invalid"},
        {"media_id": "http://example.invalid"},
        {"start_by": "yesterday"},
    ],
)
async def test_bad_message(rig, change):
    await rig.send(rig.request() | change)
    assert rig.saved[-1]["reason"] == "invalid" and not rig.loads


async def test_invalid_wire(rig):
    item = json.dumps(rig.request())
    for value in (1, "!" * 2049, item[:-1] + ',"v":1}', "{}", '{"v":NaN}'):
        with pytest.raises(ValueError):
            parse(value, True)
    with pytest.raises(ValueError):
        parse(item, False)


async def test_eligibility_catalogue_and_freshness(rig):
    r = rig
    for n, extra, reason in [
        (1, {"seconds": -1}, "expired"),
        (2, {"seconds": 10}, "expired"),
        (3, {"volume": 31}, "volume"),
        (4, {"media_id": "clip_" + "0" * 32}, "not_found"),
    ]:
        await r.send(r.request(n, **extra))
        await until(lambda reason=reason: r.saved[-1]["reason"] == reason)
    r.player.mute = 1
    await r.send(r.request(5))
    await until(lambda: r.saved[-1]["reason"] == "muted")
    r.player.mute = 0
    r.player.peer = True
    await r.send(r.request(6))
    await until(lambda: r.saved[-1]["reason"] == "grouped")
    r.player.peer = False
    r.player.capabilities = []
    await r.send(r.request(7))
    await until(lambda: r.saved[-1]["reason"] == "capability_unsupported")
    assert not r.loads
    r.player.capabilities = ["AUDIO_CLIP"]
    r.player.transport = "STOPPED"
    await r.send(r.request(8))
    await until(lambda: r.saved[-1]["phase"] == "active")
    await r.send(r.request(9))
    assert r.saved[-1]["phase"] == "busy"
    await r.db.execute_and_commit("DELETE FROM audio_clips")
    await r.send(r.request(10, priority=20))
    await until(lambda: r.saved[-1]["reason"] == "not_found")
    assert r.loads == [23] and "cancelAudioClip" not in r.player.calls


@pytest.mark.parametrize("scenario", ["dismiss", "cancel", "done_during_allocation"])
async def test_takeover_defers_refresh_until_replacement_settles(rig, monkeypatch, scenario):
    r = rig
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    polls = []
    poll = r.adapter._poll

    async def observe_poll():
        polls.append(r.adapter.audio.latest.get(("A", 2), {}).get("phase"))
        await poll()

    allocate = storage.allocate

    async def finish_before_allocation(*args):
        await r.device.socket.send_json(snapshot(("owned", "DONE")))
        await until(lambda: not r.adapter.audio.tasks)
        return await allocate(*args)

    async def respond(ws, command, options):
        if scenario == "cancel" and command["command"] == "subscribe":
            await r.cancel(2)
        await r.device.handle(ws, command, options)

    monkeypatch.setattr(r.adapter, "_poll", observe_poll)
    if scenario == "done_during_allocation":
        monkeypatch.setattr(storage, "allocate", finish_before_allocation)
    r.player.clip_handler = respond
    r.device.load = ({"success": True}, {"id": "next"})
    r.device.after_load = (snapshot(("next", "ACTIVE"), ("next", "DONE")),)
    await r.send(r.request(2, priority=10, volume=25))
    await until(lambda: not r.adapter.audio.tasks and r.readings[-1]["ready"])
    assert polls == ["cancelled_before_load" if scenario == "cancel" else "done"]
    assert not any(sample["ready"] for sample in r.readings[1:-1])
    assert r.loads == ([23] if scenario == "cancel" else [23, 25])
    cancels = [body for head, body in r.player.clips if head["command"] == "cancelAudioClip"]
    assert cancels == ([] if scenario == "done_during_allocation" else [{"id": "owned"}])


@pytest.mark.parametrize("seconds,disarm", [(2, False), (5, False), (5, True)])
async def test_takeover(rig, seconds, disarm):
    r = rig
    r.device.after_cancel = ()
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    await r.send(r.request(3, priority=20, seconds=seconds, volume=26))
    await until(lambda: "cancelAudioClip" in r.player.calls)
    if disarm:
        await r.cancel()
    await asyncio.sleep(2.5)
    await r.device.socket.send_json(snapshot(("owned", "DISMISSED")))
    if seconds == 5 and not disarm:
        await until(lambda: r.loads == [23, 26])
        r.device.after_cancel = (snapshot(("owned", "DISMISSED")),)
    else:
        await until(lambda: not r.adapter.audio.active and not r.adapter.audio.replacement)
        assert r.loads == [23]
    await r.send(r.request(2))
    assert any(e.get("order") == 2 and e["reason"] in ("closed", "superseded") for e in r.saved)


async def test_uncertain_after_restart(rig):
    r = rig
    r.device.load = "close"
    r.device.after_load = ()
    item = r.request()
    status = r.bindings["audio_status"]
    assert await r.adapter.read(status) is None
    await r.send(item)
    await until(lambda: r.saved[-1]["phase"] == "unknown")
    await r.adapter.disconnect()
    await r.db.disconnect()
    await r.db.connect()
    await r.adapter.connect()
    assert r.adapter.blocked
    assert json.loads(await r.adapter.read(status)) == r.saved[-1]
    await r.send(item)
    assert r.saved[-1]["reason"] == "session"
    await r.send(r.request(2))
    assert r.saved[-1]["reason"] == "recovery"
    with pytest.raises(ValueError):
        await r.adapter.recover("stale")
    await r.adapter.recover(r.adapter.confirmation)
    assert r.loads == [23] and not r.adapter.blocked
    assert "token=" not in str(dict(await r.db.fetchone("SELECT * FROM sonos_state")))


async def test_recovery_requires_eligible_player_and_unchanged_confirmation(rig):
    r = rig
    r.device.load, r.device.after_load = "close", ()
    await r.send(r.request())
    await until(lambda: r.adapter.blocked and not r.adapter.audio.tasks)
    confirmation = r.adapter.confirmation
    r.player.mute = 1
    with pytest.raises(ValueError, match="Ineligible"):
        await r.adapter.recover(confirmation)
    assert r.adapter.pending and r.adapter.admitting

    async def reload_before_reply(ws, command, options):
        await r.adapter.reload_bindings(list(r.bindings.values()))
        await r.device.handle(ws, command, options)

    r.player.mute = 0
    r.player.clip_handler = reload_before_reply
    with pytest.raises(ValueError, match="Changed"):
        await r.adapter.recover(confirmation)
    assert r.adapter.pending and r.adapter.confirmation != confirmation
    assert await r.db.fetchone("SELECT 1 FROM sonos_effects")

    r.player.clip_handler = r.device.handle
    await r.adapter.recover(r.adapter.confirmation)
    assert not r.adapter.pending and not await r.db.fetchone("SELECT 1 FROM sonos_effects")
    assert r.player.calls.count("loadAudioClip") == 1 and "cancelAudioClip" not in r.player.calls


async def test_limit_and_idle(rig, monkeypatch):
    r = rig
    monkeypatch.setattr(announcements, "IDLE", 0.03)
    r.device.after_load = (snapshot(("owned", "DONE")),)
    first = r.request()
    await r.send(first)
    await until(lambda: "A" in r.adapter.audio.closed)
    await r.send(r.request(2))
    assert r.saved[-1]["reason"] == "closed"
    monkeypatch.setattr(announcements, "LIMIT", 2)
    await r.cancel(1, "C")
    await until(lambda: first["session"] != r.adapter.audio.session)
    await r.send(first)
    assert r.saved[-1]["reason"] == "session" and r.loads == [23]


async def test_backup_preserves_allocation_and_pending_effect(rig):
    r = rig
    r.device.load = "close"
    await r.send(r.request())
    await until(lambda: r.adapter.blocked)
    with closing(sqlite3.connect(r.db._path)) as live, closing(sqlite3.connect(":memory:")) as backup:
        copy_for_backup(live, backup)
        assert backup.execute("SELECT number FROM sonos_state").fetchone() == (1,)
        event, phase = backup.execute("SELECT event,phase FROM sonos_effects").fetchone()
        assert json.loads(event)["episode"] == "A" and phase == "loading"


async def test_ambiguous_commit_blocks_redelivery(rig, monkeypatch):
    r = rig
    allocate = announcements.storage.allocate

    async def lost_reply(*args):
        await allocate(*args)
        raise sqlite3.OperationalError

    monkeypatch.setattr(announcements.storage, "allocate", lost_reply)
    item = r.request()
    await r.send(item)
    await r.send(item)
    assert r.saved[-1]["reason"] == "storage" and r.adapter.blocked
    await r.send(r.request(2))
    assert r.saved[-1]["reason"] == "recovery"
    assert not r.loads and (await r.db.fetchone("SELECT number FROM sonos_state"))["number"] == 1


async def test_four_players_isolated(rig, monkeypatch):
    from obs.adapters import registry

    r = rig
    adapters = [r.adapter]
    bindings = [r.bindings["audio_request"]]
    devices = [r.device]
    for index in range(2, 5):
        player = Player()
        player.uid = player.websocket_id = f"RINCON_00112233445{index}01400"
        player.host = f"127.0.0.{index}"
        r.player.players[player.host] = player
        device = AudioPlayer(player)
        device.recording = r.fetch
        devices.append(device)
        adapter = SonosAdapter(EventBus(), {"host": player.host, "player_id": player.uid, "playback": "native"})
        binding = bindings[0].model_copy(update={"id": uuid.uuid4(), "adapter_instance_id": adapter._instance_id, "datapoint_id": uuid.uuid4()})
        adapters.append(adapter)
        bindings.append(binding)
        await adapter.reload_bindings([binding])
        await adapter.connect()
    monkeypatch.setattr(registry, "_instances", {a.owner: a for a in adapters})
    _, _, slow, offline = r.player.players.values()
    clock = asyncio.get_running_loop().time
    output = EventBus()
    delivered = []

    async def record(event):
        delivered.append(clock() - event.value)

    async def sample():
        delivered.clear()
        for _ in range(100):
            start = clock()
            await asyncio.sleep(0.002)
            await output.publish(DataValueEvent(uuid.uuid4(), start, "good", "api"))
        assert len(delivered) == 100
        return sorted(delivered)[94], max(delivered)

    output.subscribe(DataValueEvent, record)
    try:
        await until(lambda: all(a.connected for a in adapters))
        baseline, _ = await sample()
        slow.block = asyncio.Event()
        offline.offline = True
        start = clock()
        items = [r.request(session=a.audio.session, volume=20 + i) for i, a in enumerate(adapters)]
        await asyncio.gather(*(a.write(b, json.dumps(item)) for a, b, item in zip(adapters, bindings, items, strict=True)))
        measurement = asyncio.create_task(sample())
        await until(lambda: len(r.loads) == 2 and slow.waiting.is_set())
        elapsed = clock() - start
        p95, worst = await measurement
        assert sorted(r.loads) == [20, 21] and elapsed < 2
        assert p95 - baseline < 0.1
        slow.block.set()
        await until(lambda: adapters[2].audio.active is not None and len(r.loads) == 3)
        offline.offline = False
        await until(lambda: not adapters[3].audio.active)
        await adapters[3].write(bindings[3], json.dumps(r.request(2, session=adapters[3].audio.session)))
        await until(lambda: len(r.loads) == 4)
        for device in devices:
            device.after_cancel = ()
        start = clock()
        await registry.stop_all()
        shutdown = clock() - start
        print(f"healthy={elapsed:.3f}s n=100 baseline={baseline:.4f}s p95={p95:.4f}s max={worst:.4f}s shutdown={shutdown:.3f}s")
        assert shutdown < 5
        assert all(a.blocked and not a.audio.tasks for a in adapters)
        assert all(p.calls.count("cancelAudioClip") == 1 for p in r.player.players.values())
    finally:
        slow.block.set()
        await asyncio.gather(*(a.disconnect() for a in adapters))


async def test_simultaneous_recordings_and_no_delivery_fallback(rig, monkeypatch, caplog):
    r = rig
    caplog.set_level("DEBUG", logger="sonos_websocket")
    data = (b"\xff\xfb\x94\xc0" + bytes(380)) * 72
    async with r.db.transaction():
        other = (await audio.add(r.db, "Second", data))["media_id"]
    deliveries = []

    async def fetch(options):
        key = urlsplit(options["streamUrl"]).query.removeprefix("token=")
        deliveries.append((audio.retrieve(key, HOST), options["volume"]))

    r.device.recording = fetch
    first, second = r.request(), r.request(2, media_id=other, volume=12)
    await asyncio.gather(r.send(first), r.send(second))
    await until(lambda: any(e["phase"] == "active" for e in r.saved))
    assert deliveries == [(r.data, 23)]
    assert any(e["phase"] == "busy" and e["order"] == 2 for e in r.saved)
    await r.send(second)
    assert len(audio._grants) == 1
    await r.cancel(1)
    await until(lambda: r.saved[-1]["phase"] == "dismissed")
    r.device.after_load = (snapshot(("owned", "ERROR")),)
    await r.send(r.request(3, media_id=other, volume=12))
    await until(lambda: r.saved[-1]["phase"] == "failed")
    assert deliveries == [(r.data, 23), (data, 12)]
    assert all(token not in caplog.text for token in audio._grants)
    monkeypatch.setattr(audio, "MAX_LINKS", 2)
    await r.send(r.request(4))
    await until(lambda: r.saved[-1]["reason"] == "capacity")
    monkeypatch.setattr(config.get_settings(), "audio", config.AudioSettings())
    await r.send(r.request(5))
    await until(lambda: r.saved[-1]["reason"] == "delivery_disabled")
    assert r.saved[-1]["phase"] == "skipped" and r.saved[-1]["order"] == 5
    assert r.player.calls.count("loadAudioClip") == 2


async def test_cancel_during_resolution_and_lost_identifier(rig, monkeypatch):
    r = rig
    resolving = asyncio.Event()
    release = asyncio.Event()
    resolve = audio.resolve

    async def delay(*args):
        link = await resolve(*args)
        resolving.set()
        await release.wait()
        return link

    monkeypatch.setattr(audio, "resolve", delay)
    await r.send(r.request())
    await asyncio.wait_for(resolving.wait(), 1)
    await r.cancel(1)
    release.set()
    await until(lambda: r.saved[-1]["phase"] == "cancelled_before_load")
    assert not r.loads
    r.device.load = None
    r.device.after_load = ()
    await r.send(r.request(2))
    await until(lambda: r.loads)
    await r.cancel(2)
    assert "cancelAudioClip" not in r.player.calls
    await r.device.socket.send_json([{"success": True}, {"id": "owned"}])
    await until(lambda: r.saved[-1]["phase"] == "dismissed")
    assert r.player.clips[-1][1] == {"id": "owned"}
    assert r.player.calls.count("cancelAudioClip") == 1


async def test_ambiguous_shutdown_and_player_replacement(rig):
    r = rig
    r.device.load = "close"
    await r.send(r.request())
    await until(lambda: r.adapter.blocked)
    await r.adapter.disconnect()
    new_player = "RINCON_8899"
    r.player.uid = r.player.websocket_id = new_player
    AudioPlayer(r.player)
    replacement = SonosAdapter(EventBus(), CONFIG | {"player_id": new_player, "playback": "native"}, instance_id=r.adapter._instance_id)
    await replacement.reload_bindings(list(r.bindings.values()))
    await replacement.connect()
    try:
        assert replacement.blocked
        with pytest.raises(ValueError, match="original player"):
            await replacement.recover(replacement.confirmation)
        assert replacement.blocked and r.loads == [23]
    finally:
        await replacement.disconnect()


@pytest.mark.parametrize("component", ["soco", "websocket"])
async def test_missing_client_isolation(rig, monkeypatch, component):
    from obs.adapters.sonos import adapter as module

    r = rig
    await r.adapter.disconnect()
    with monkeypatch.context() as patch:
        patch.setattr(module, "SoCo" if component == "soco" else "exception", None)
        degraded = SonosAdapter(EventBus(), CONFIG | {"playback": "native"}, instance_id=r.adapter._instance_id)
        await degraded.reload_bindings(list(r.bindings.values()))
        await degraded.connect()
        try:
            await until(lambda: degraded._state)
            assert degraded.diagnostics()["reason"] == component
            assert degraded.connected == (component == "websocket")
            if component == "websocket":
                assert degraded._state["volume"] == r.player.volume and not degraded.admitting
            else:
                await degraded.write(r.bindings["audio_request"], json.dumps(r.request(session=degraded.audio.session)))
                await until(lambda: not degraded.audio.active)
            assert not r.loads
        finally:
            await degraded.disconnect()
    await r.adapter.connect()
    await until(lambda: r.adapter.connected)
    assert not r.loads
    await r.send(r.request())
    await until(lambda: r.loads == [23])


@pytest.mark.parametrize("phase", ["begin", "owned", "cancel_requested", "clear", "outcome"])
async def test_storage_failures_fence_player(rig, monkeypatch, phase):
    r = rig
    store = announcements.storage
    original = store.effect

    async def fail(*args):
        raise sqlite3.OperationalError("test fault")

    async def effect(*args):
        if (args[3] or "clear") == phase:
            await fail()
        return await original(*args)

    if phase in {"begin", "outcome"}:
        monkeypatch.setattr(store, phase, fail)
    else:
        monkeypatch.setattr(store, "effect", effect)
    if phase == "clear":
        r.device.after_load = (snapshot(("owned", "DONE")),)
    await r.send(r.request())
    if phase == "cancel_requested":
        await until(lambda: r.saved[-1]["phase"] == "active")
        await r.cancel(1)
    await until(lambda: r.adapter.blocked and not r.adapter.audio.active)
    await r.send(r.request(2))
    assert r.saved[-1]["reason"] == "recovery"
    assert r.loads == ([] if phase in {"begin", "outcome"} else [23])


async def test_single_writer_and_reentrant_completion(rig):
    r = rig
    second = SonosAdapter(EventBus(), CONFIG | {"playback": "native"})
    await second.reload_bindings([r.bindings["audio_request"].model_copy(update={"adapter_instance_id": second._instance_id})])
    await second.connect()
    try:
        await until(lambda: second.connected)
        assert not second.admitting and second.reason() == "bindings"
        r.device.after_load = (snapshot(("owned", "ACTIVE"), ("owned", "DONE")),)

        async def repeat(event):
            if event.binding_id == r.bindings["audio_status"].id:
                result = json.loads(event.value)
                if result["phase"] == "done" and result["order"] == 1:
                    await r.send(r.request(2))

        r.bus.subscribe(DataValueEvent, repeat)
        await r.send(r.request())
        await until(lambda: r.saved[-1]["phase"] == "done" and r.saved[-1]["order"] == 2)
        assert r.loads == [23, 23]
    finally:
        await second.disconnect()


async def test_disarm_budget_includes_wait_for_identifier(rig):
    r = rig
    r.device.load = None
    r.device.after_load = r.device.after_cancel = ()
    await r.send(r.request())
    await until(lambda: r.loads)
    loop = asyncio.get_running_loop()
    start = loop.time()
    await r.cancel(1)
    assert r.adapter.audio.active.request.cancel.is_set() and loop.time() - start < 0.1
    await asyncio.sleep(0.45)
    await r.cancel()  # A second control must not extend the original budget.
    assert "cancelAudioClip" not in r.player.calls
    await r.device.socket.send_json([{"success": True}, {"id": "owned"}])
    await until(lambda: r.saved[-1]["phase"] == "cancel_accepted")
    assert r.adapter.audio.active
    await until(lambda: r.saved[-1]["phase"] == "unknown")
    elapsed = loop.time() - start
    assert r.adapter.blocked and r.saved[-1]["reason"] == "status_unknown"
    pending = await r.db.fetchone("SELECT clip FROM sonos_effects")
    assert pending["clip"] == "owned"
    assert r.player.clips[-1][1] == {"id": "owned"}
    assert r.player.calls.count("cancelAudioClip") == len(r.loads) == 1
    logging.getLogger(__name__).info("Disarm to unresolved with delayed ID: %.1f ms", elapsed * 1000)
    assert elapsed < 3, elapsed


async def test_disarm_without_identifier_never_guesses(rig):
    r = rig
    r.device.load = None
    r.device.after_load = (snapshot(("foreign", "ACTIVE")),)
    await r.send(r.request())
    await until(lambda: r.loads)
    loop = asyncio.get_running_loop()
    start = loop.time()
    await r.cancel()
    await until(lambda: r.saved[-1]["phase"] == "unknown")
    elapsed = loop.time() - start
    assert r.adapter.blocked and r.saved[-1]["reason"] == "load_unknown"
    assert "cancelAudioClip" not in r.player.calls and len(r.loads) == 1
    logging.getLogger(__name__).info("Disarm to unresolved without ID: %.1f ms", elapsed * 1000)
    assert elapsed < 3


async def test_second_press_while_periodic_read_straddles_done(rig, monkeypatch):
    from aiohttp import web

    r = rig
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    captured, release = asyncio.Event(), asyncio.Event()
    prepare = web.Response.prepare
    resolve = audio.resolve

    async def hold_mute(response, request):
        if request.headers.get("SOAPACTION", "").endswith("#GetMute"):
            captured.set()
            await release.wait()
        return await prepare(response, request)

    async def resolve_second(*args):
        media = await resolve(*args)
        release.set()  # The periodic read completes as the next preflight begins.
        return media

    monkeypatch.setattr(web.Response, "prepare", hold_mute)
    monkeypatch.setattr(audio, "resolve", resolve_second)
    r.adapter._refresh.set()
    try:
        await until(captured.is_set)
        await r.device.socket.send_json(snapshot(("owned", "DONE")))
        await until(lambda: not r.adapter.audio.tasks)
        assert r.saved[-1]["phase"] == "done" and not r.readings[-1]["ready"]
        r.player.calls.clear()
        r.device.load = ({"success": True}, {"id": "next"})
        r.device.after_load = (snapshot(("next", "ACTIVE"), ("next", "DONE")),)
        await r.send(r.request(2, volume=25))
        await until(lambda: not r.adapter.audio.tasks and r.readings[-1]["ready"])
    finally:
        release.set()
    assert r.saved[-1]["phase"] == "done" and r.loads == [23, 25]
    # The initial check joins the poll. Both reservation checks are fresh.
    before_load = r.player.calls[: r.player.calls.index("loadAudioClip")]
    assert before_load.count("GetMute") == 2


@pytest.mark.parametrize(
    ("change", "refusal", "reason"),
    [
        ({"mute": 1}, "muted", "muted"),
        ({"peer": True}, "grouped", "grouped"),
        ({"success": False}, "capability_unknown", "unknown"),
        ({"offline": True}, "unavailable", "unknown"),
    ],
)
async def test_delayed_success_cannot_replace_newer_refusal(rig, monkeypatch, change, refusal, reason):
    from aiohttp import web

    r = rig
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    captured, release = asyncio.Event(), asyncio.Event()
    send = web.WebSocketResponse.send_json

    async def hold_groups(ws, data, **kwargs):
        if "players" in data[1] and not captured.is_set():
            captured.set()
            await release.wait()
        await send(ws, data, **kwargs)

    monkeypatch.setattr(web.WebSocketResponse, "send_json", hold_groups)
    try:
        await r.device.socket.send_json(snapshot(("owned", "DONE")))
        await until(lambda: captured.is_set() and not r.adapter.audio.tasks)
        assert r.saved[-1]["phase"] == "done"
        previous = r.adapter.last_poll
        vars(r.player).update(change)
        await r.send(r.request(2))
        await until(lambda: not r.adapter.audio.tasks)
        assert r.saved[-1]["phase"] == "skipped" and r.saved[-1]["reason"] == refusal
    finally:
        release.set()
    await until(lambda: r.adapter.last_poll != previous)
    assert not any(sample["ready"] for sample in r.readings[1:])
    assert r.readings[-1]["reason"] == r.adapter.reason() == reason and r.loads == [23]

    vars(r.player).update(mute=0, peer=False, offline=False, success=True)
    await r.adapter.reload_bindings(list(r.bindings.values()))
    await until(lambda: r.readings[-1]["ready"])
    assert r.player.calls.count("loadAudioClip") == 1


async def test_newer_poll_supersedes_refusal_awaiting_storage(rig, monkeypatch):
    r = rig
    outcome = storage.outcome
    writing, release = asyncio.Event(), asyncio.Event()

    async def hold_refusal(owner, result):
        if result["reason"] == "muted":
            writing.set()
            await release.wait()
        await outcome(owner, result)

    monkeypatch.setattr(storage, "outcome", hold_refusal)
    r.player.mute = 1
    try:
        await r.send(r.request())
        await until(writing.is_set)
        r.player.mute = 0
        before = r.adapter.last_poll
        r.adapter._refresh.set()
        await until(lambda: r.adapter.last_poll != before)
        assert not r.readings[-1]["ready"]
    finally:
        release.set()
    await until(lambda: not r.adapter.audio.tasks)
    assert r.saved[-1]["reason"] == "muted" and not r.loads
    assert r.readings[-1]["ready"] and r.adapter.readiness()["ready"]


async def test_reload_during_grouped_readiness_stops_old_publication(rig):
    r = rig
    bindings = list(r.bindings.values())
    retired = r.bindings["audio_ready"].model_copy(update={"id": uuid.uuid4(), "datapoint_id": uuid.uuid4()})
    published = []

    async def reload_on_grouped(event):
        published.append(event.binding_id)
        if json.loads(event.value)["reason"] == "grouped":
            r.player.peer = False
            await r.adapter.reload_bindings(bindings)

    r.bus.subscribe(DataValueEvent, reload_on_grouped)
    r.player.peer = True
    await r.adapter.reload_bindings([*bindings, retired])
    await until(lambda: len(published) >= 2 and r.readings[-1]["ready"])
    grouped, recovered = r.readings[-2:]
    assert grouped["reason"] == "grouped" and not grouped["ready"]
    assert recovered["session"] != grouped["session"]
    assert published == [r.bindings["audio_ready"].id] * 2
    assert not r.loads


async def test_unanswered_discovery_supersedes_completion_poll(rig, monkeypatch):
    from aiohttp import web

    r = rig
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    previous = r.adapter.last_poll
    r.player.success = False
    r.adapter._refresh.set()
    await until(lambda: r.adapter.last_poll != previous)
    assert r.adapter._state["audio_clip"] == "unknown"
    r.player.success = True

    captured, release = asyncio.Event(), asyncio.Event()
    send = web.WebSocketResponse.send_json

    async def hold_success(ws, data, **kwargs):
        if "players" in data[1] and not captured.is_set():
            captured.set()
            await release.wait()
        await send(ws, data, **kwargs)

    monkeypatch.setattr(web.WebSocketResponse, "send_json", hold_success)
    try:
        await r.device.socket.send_json(snapshot(("owned", "DONE")))
        await until(lambda: captured.is_set() and not r.adapter.audio.tasks)
        assert r.saved[-1]["phase"] == "done"
        previous = r.adapter.last_poll
        calls = len(r.player.calls)
        r.player.silent = True
        # The player's discovery timeout must precede the request deadline.
        monkeypatch.setattr("obs.adapters.sonos.adapter._TIMEOUT", 0.5)
        second = r.request(2, seconds=5)
        await r.send(second)
        await until(lambda: "getGroups" in r.player.calls[calls:])
    finally:
        release.set()

    await until(lambda: r.adapter.last_poll != previous and not r.adapter.audio.tasks)
    assert r.saved[-1]["order"] == 2 and r.saved[-1]["phase"] == "skipped"
    assert "subscribe" not in r.player.calls[calls:]
    assert r.readings[-1]["reason"] == r.adapter.reason() == "unknown"
    assert not any(sample["ready"] for sample in r.readings[1:])
    assert not await r.db.fetchone("SELECT 1 FROM sonos_effects")

    r.player.silent = False
    r.adapter._refresh.set()
    await until(lambda: r.readings[-1]["ready"])
    assert r.readings[-1]["session"] == second["session"]
    await r.send(second)
    assert r.saved[-1]["phase"] == "skipped" and not r.adapter.audio.tasks
    assert r.loads == [23] and r.player.calls.count("loadAudioClip") == 1
    assert "cancelAudioClip" not in r.player.calls


async def test_state_read_timeout_inhibits_until_fresh_poll(rig, monkeypatch):
    async def timed_out():
        raise TimeoutError

    with monkeypatch.context() as patch:
        patch.setattr(rig.adapter, "_read", timed_out)
        await rig.send(rig.request())
        await until(lambda: not rig.adapter.audio.tasks)
    assert rig.saved[-1]["phase"] == "skipped"
    assert rig.readings[-1]["reason"] == "unknown"
    rig.adapter._refresh.set()
    await until(lambda: rig.readings[-1]["ready"])
    assert not rig.loads


async def test_local_read_contention_expires_without_player_failure(rig):
    calls = list(rig.player.calls)
    async with rig.adapter._reads:
        await rig.send(rig.request(seconds=0.25))
        await until(lambda: not rig.adapter.audio.tasks)
    assert rig.saved[-1]["reason"] == "expired" and rig.saved[-1]["number"] == 1
    assert rig.readings[-1]["ready"] and rig.player.calls == calls


async def test_silent_completion_poll_recovers_without_replaying(rig, monkeypatch):
    await rig.send(rig.request())
    await until(lambda: rig.saved[-1]["phase"] == "active")
    monkeypatch.setattr("obs.adapters.sonos.adapter._TIMEOUT", 0.5)
    rig.player.silent = True
    await rig.device.socket.send_json(snapshot(("owned", "DONE")))
    await until(lambda: rig.readings[-1]["reason"] == "unknown")
    assert not any(sample["ready"] for sample in rig.readings[1:])
    rig.player.silent = False
    rig.adapter._refresh.set()
    await until(lambda: rig.readings[-1]["ready"])
    assert rig.saved[-1]["phase"] == "done" and rig.loads == [23]
