"""Session admission and last-moment eligibility against a loopback player."""

import asyncio
import logging
from time import monotonic

import pytest

from obs import audio
from obs.adapters.sonos import announcements, storage
from tests.adapters.test_sonos_audio import catalogue_rig  # noqa: F401
from tests.sonos_player import snapshot, synthetic_player, until  # noqa: F401


@pytest.mark.parametrize("control", ["close", "cancel_both", "foreign", "reload"])
async def test_inhibit_while_reservation_and_allocation_wait_for_sqlite(rig, monkeypatch, control):
    r = rig
    session = r.adapter.audio
    begin = storage.begin
    waiting = asyncio.Event()
    proceed = asyncio.Event()

    async def reserve(*args):
        waiting.set()
        await proceed.wait()
        await begin(*args)

    monkeypatch.setattr(storage, "begin", reserve)
    r.device.after_load = (snapshot(("owned", "ACTIVE"), ("owned", "DONE")),)
    await r.send(r.request(1, volume=10))
    await asyncio.wait_for(waiting.wait(), 2)
    async with r.db.transaction():
        proceed.set()
        replacement = asyncio.create_task(r.send(r.request(2, priority=5, volume=20)))
        await until(lambda: session.allocating is not None)
        jobs = (session.active, session.allocating)
        start = monotonic()
        if control == "reload":
            controls = [asyncio.create_task(r.adapter.reload_bindings(list(r.bindings.values())))]
        elif control == "cancel_both":
            controls = [asyncio.create_task(r.cancel(n)) for n in (1, 2)]
        else:
            controls = [asyncio.create_task(r.cancel(episode="B" if control == "foreign" else "A"))]
        if control != "foreign":
            async with asyncio.timeout(0.1):
                await asyncio.gather(*(job.request.cancel.wait() for job in jobs))
            elapsed = monotonic() - start
            logging.getLogger(__name__).info("SQLite contention, %s inhibited both jobs in %.1f ms", control, elapsed * 1000)
            assert elapsed < 0.1
        await asyncio.sleep(0.15)
        assert not r.loads and not replacement.done()
        assert all(job.request.cancel.is_set() == (control != "foreign") for job in jobs)
    await asyncio.gather(replacement, *controls)
    await until(lambda: not session.tasks)
    assert not await r.db.fetchone("SELECT 1 FROM sonos_effects")
    assert (await r.db.fetchone("SELECT number FROM sonos_state"))["number"] == 2
    if control == "foreign":
        assert r.loads[-1] == 20
    else:
        assert not r.loads and not {"loadAudioClip", "cancelAudioClip"}.intersection(r.player.calls)
        assert all(session.latest["A", n]["phase"] in ("cancelled_before_load", "skipped") for n in (1, 2))
        await r.send(r.request(1, "C"))
        await until(lambda: not r.adapter.audio.tasks)
        assert r.loads == [23] and r.adapter.audio.latest["C", 1]["number"] == 3


@pytest.mark.parametrize("change", ["muted", "grouped", "occupied", "terminal", "socket"])
async def test_change_after_reservation(rig, monkeypatch, change):
    r = rig
    begin = storage.begin

    async def reserve(*args):
        await begin(*args)
        if change == "muted":
            r.player.mute = 1
        elif change == "grouped":
            r.player.peer = True
        elif change == "socket":
            # The database committed, but the worker has yet to see begin return.
            await r.device.socket.close()
            await asyncio.sleep(0.05)
        else:
            await r.device.socket.send_json(snapshot(("other", "ACTIVE" if change == "occupied" else "DONE")))
            await asyncio.sleep(0.05)

    r.device.after_load = (snapshot(("owned", "DONE")),)
    with monkeypatch.context() as patch:
        patch.setattr(storage, "begin", reserve)
        item = r.request()
        await r.send(item)
        await until(lambda: not r.adapter.audio.tasks)
        await r.send(item)
    if change == "terminal":
        assert r.loads == [23]
    else:
        expected = "unavailable" if change == "socket" else change
        assert r.saved[-1]["reason"] == expected and r.saved[-1]["phase"] == "skipped"
        assert not r.loads and "loadAudioClip" not in r.player.calls
    assert not await r.db.fetchone("SELECT 1 FROM sonos_effects")
    assert "cancelAudioClip" not in r.player.calls
    r.player.mute = 0
    r.player.peer = False
    await r.send(r.request(2, volume=13))
    await until(lambda: not r.adapter.audio.tasks)
    assert r.loads.count(13) == 1


@pytest.mark.parametrize("last", ["play", "close", "cancel"])
async def test_full_session_keeps_ownership_and_control(rig, monkeypatch, last):
    r = rig
    monkeypatch.setattr(announcements, "LIMIT", 2)
    session = r.adapter.audio
    if last == "play":
        await r.cancel(1, "B")
    first = r.request()
    await r.send(first)
    await until(lambda: r.saved[-1]["phase"] == "active")
    if last != "play":
        await r.cancel(None if last == "close" else 1, "B")
    assert session.full and not r.adapter.readiness()["ready"]
    await r.send(first)
    assert r.saved[-1]["phase"] == "active"
    await r.send(r.request(2, priority=10))
    assert r.saved[-1]["reason"] == "session_full"
    for i in range(3, 8):
        await r.cancel(i, "C")
        await r.cancel(None, f"D{i}")
    assert len(session.seen) + len(session.closed) + len(session.cancelled) == 2
    assert not session.active.request.cancel.is_set() and not r.player.calls.count("cancelAudioClip")
    r.device.after_cancel = ()
    await r.cancel(None if last == "cancel" else 1)
    await until(lambda: "cancelAudioClip" in r.player.calls)
    await r.cancel(1)
    assert (await r.db.fetchone("SELECT phase FROM sonos_effects"))["phase"] == "cancelling"
    await r.device.socket.send_json(snapshot(("owned", "DISMISSED")))
    await until(lambda: r.adapter.audio is not session)
    assert r.saved[-1]["phase"] == "dismissed"
    assert [opts for h, opts in r.player.clips if h["command"] == "cancelAudioClip"] == [{"id": "owned"}]
    await r.send(first)
    assert r.saved[-1]["reason"] == "session"
    r.device.after_load = (snapshot(("owned", "DONE")),)
    await r.send(r.request(volume=12))
    await until(lambda: not r.adapter.audio.tasks)
    assert r.loads == [23, 12] and r.saved[-1]["number"] == 2


async def test_last_entry_can_take_over_and_finish(rig, monkeypatch):
    r = rig
    monkeypatch.setattr(announcements, "LIMIT", 2)
    session = r.adapter.audio
    await r.send(r.request())
    await until(lambda: r.saved[-1]["phase"] == "active")
    r.device.after_load = (snapshot(("owned", "DONE")),)
    await asyncio.gather(r.send(r.request(2, priority=5, volume=19)), r.send(r.request(3, priority=6)))
    await until(lambda: r.adapter.audio is not session)
    assert any(s["reason"] == "session_full" and s["order"] == 3 for s in r.saved)
    assert session.latest["A", 2]["phase"] == "done_without_active"
    assert r.loads == [23, 19] and r.player.calls.count("cancelAudioClip") == 1


@pytest.mark.parametrize("change, reason", [({"mute": 1}, "muted"), ({"capabilities": []}, "unsupported"), ({"capabilities": None}, "unknown")])
async def test_readiness_tracks_player_eligibility(rig, change, reason):
    vars(rig.player).update(change)
    await rig.adapter._poll()
    assert not rig.readings[-1]["ready"] and rig.readings[-1]["reason"] == reason
    rig.player.mute = 0
    rig.player.capabilities = ["AUDIO_CLIP"]
    await rig.adapter._poll()
    assert rig.readings[-1]["ready"] and not rig.player.clips


async def test_expired_media_link_is_not_dispatched_or_retried(rig, monkeypatch):
    event = rig.request()
    with monkeypatch.context() as patch:
        patch.setattr(audio, "LIFETIME", 0)
        await rig.send(event)
        await until(lambda: not rig.adapter.audio.tasks)
    assert rig.saved[-1]["reason"] == "expired" and rig.saved[-1]["number"] == 1
    await rig.send(event)
    assert rig.saved[-1]["reason"] == "expired" and not rig.player.clips
    rig.device.after_load = (snapshot(("owned", "DONE")),)
    await rig.send(rig.request(2, volume=13))
    await until(lambda: not rig.adapter.audio.tasks)
    assert rig.loads == [13] and rig.player.calls.count("loadAudioClip") == 1


@pytest.mark.parametrize("reason", ["muted", "unsupported"])
async def test_ineligible_replacement_preserves_owned_clip(rig, monkeypatch, reason):
    await rig.send(rig.request())
    await until(lambda: rig.saved[-1]["phase"] == "active")
    if reason == "unsupported":
        rig.player.capabilities = []
    else:
        read = rig.adapter._read

        async def mute_after_read():
            state = await read()
            rig.player.mute = 1
            return state

        monkeypatch.setattr(rig.adapter, "_read", mute_after_read)
    await rig.send(rig.request(2, priority=10))
    await until(lambda: rig.adapter.audio.replacement is None)
    assert rig.saved[-1]["order"] == 2 and rig.saved[-1]["reason"] == reason
    assert rig.player.calls.count("loadAudioClip") == 1 and "cancelAudioClip" not in rig.player.calls
    await rig.cancel(1)
    await until(lambda: not rig.adapter.audio.tasks)
    assert rig.saved[-1]["phase"] == "dismissed" and rig.player.clips[-1][1] == {"id": "owned"}


@pytest.mark.parametrize("change", ["cancel", "mute"])
async def test_change_during_subscription_blocks_load(rig, change):
    async def before_reply(ws, command, options):
        if change == "cancel":
            await rig.cancel(1)
        else:
            rig.player.mute = 1
        await rig.device.handle(ws, command, options)

    rig.player.clip_handler = before_reply
    await rig.send(rig.request())
    await until(lambda: not rig.adapter.audio.tasks)
    result = rig.saved[-1]
    assert result["op"] == "play"
    if change == "cancel":
        assert result["phase"] == "cancelled_before_load"
    else:
        assert result["phase"] == "skipped" and result["reason"] == "muted"
    assert [cmd["command"] for cmd, _ in rig.player.clips] == ["subscribe"]
    assert not await rig.db.fetchone("SELECT 1 FROM sonos_effects")


@pytest.mark.parametrize("action", ["cancel", "lose_before_load", "lose_before_cancel"])
async def test_cancel_during_reader_handoff(rig, monkeypatch, action):
    from obs.adapters.sonos.clips import StatusSocket

    original = StatusSocket.wait_or_cancel

    async def handoff(socket, signal):
        await original(socket, signal)
        if not signal.is_set():
            return
        # The first reader yields to load. Once loaded, the next yields to cancel.
        if action == "cancel":
            await rig.cancel(1)
        elif action == "lose_before_load" or rig.loads:
            await socket.close()

    monkeypatch.setattr(StatusSocket, "wait_or_cancel", handoff)
    await rig.send(rig.request())
    if action == "lose_before_cancel":
        await until(lambda: rig.saved[-1]["phase"] == "active")
        await rig.cancel(1)
    await until(lambda: not rig.adapter.audio.tasks)
    assert "cancelAudioClip" not in rig.player.calls
    if action == "lose_before_cancel":
        assert rig.saved[-1]["phase"] == "unknown" and rig.saved[-1]["reason"] == "cancel_unknown"
        assert rig.adapter.pending and await rig.db.fetchone("SELECT 1 FROM sonos_effects")
        assert rig.loads == [23] and rig.player.calls.count("loadAudioClip") == 1
    else:
        assert rig.saved[-1]["phase"] == ("cancelled_before_load" if action == "cancel" else "skipped")
        assert not rig.loads and "loadAudioClip" not in rig.player.calls
        assert not await rig.db.fetchone("SELECT 1 FROM sonos_effects")


async def test_session_rotation_during_shutdown_does_not_replace_owner(rig, monkeypatch):
    monkeypatch.setattr(announcements, "LIMIT", 1)
    session = rig.adapter.audio
    await rig.send(rig.request())
    await until(lambda: rig.saved[-1]["phase"] == "active")
    rig.adapter.begin_shutdown()
    await until(lambda: not session.tasks)
    assert rig.adapter.audio is session and not rig.adapter.admitting
    assert rig.saved[-1]["phase"] == "dismissed" and rig.player.calls.count("cancelAudioClip") == 1


async def test_idle_expiry_can_fill_last_entry(rig, monkeypatch):
    monkeypatch.setattr(announcements, "LIMIT", 2)
    monkeypatch.setattr(announcements, "IDLE", 0.05)
    session = rig.adapter.audio
    rig.device.after_load = (snapshot(("owned", "DONE")),)
    await rig.send(rig.request())
    await until(lambda: rig.adapter.audio is not session)
    assert session.closed == {"A"} and rig.loads == [23]
