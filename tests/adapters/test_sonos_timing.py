"""End-to-end timing at the adapter, SQLite and loopback player boundaries."""

import asyncio
import json
import logging
from time import monotonic
from urllib.parse import urlsplit

import pytest

from obs import audio
from obs.adapters.sonos import announcements, configuration
from obs.core.event_bus import DataValueEvent
from tests.adapters.test_sonos_audio import catalogue_rig  # noqa: F401
from tests.sonos_player import snapshot, synthetic_player, until  # noqa: F401

logger = logging.getLogger(__name__)


@pytest.mark.parametrize("hold, reply", [(0.25, "dismissed"), (3.3, "dismissed"), (3.3, "lost"), (3.3, "ack_only")])
async def test_owned_cancel_during_sqlite_contention(rig, hold, reply):
    r = rig
    frames = []
    results = []
    data = r.data * 6
    async with r.db.transaction():
        recording = await audio.add(r.db, "Long tone", data)
    assert recording["duration"] == pytest.approx(7.2)

    async def download(options):
        token = urlsplit(options["streamUrl"]).query.removeprefix("token=")
        assert audio.retrieve(token, r.player.host) == data

    async def observe(ws, command, options):
        if command["command"] == "cancelAudioClip":
            frames.append((monotonic(), options))
        await r.device.handle(ws, command, options)

    async def collect(event):
        if event.binding_id == r.bindings["audio_status"].id:
            result = json.loads(event.value)
            if result["op"] == "play" and result["phase"] in ("unknown", "dismissed"):
                results.append((monotonic(), result))

    r.bus.subscribe(DataValueEvent, collect)
    r.player.clip_handler = observe
    r.device.recording = download
    if reply == "lost":
        r.device.cancel = None
    if reply != "dismissed":
        r.device.after_cancel = (snapshot(("foreign", "DISMISSED")),)
    session = r.adapter.audio
    assert not (await configuration.diagnostics(r.db, r.adapter.owner, r.adapter))["pending"]
    play = r.request(media_id=recording["media_id"])
    await r.send(play)
    await until(lambda: r.saved[-1]["phase"] == "active")
    job = session.active
    async with r.db.transaction():
        start = monotonic()
        close = asyncio.create_task(r.cancel())
        await asyncio.wait_for(job.request.cancel.wait(), 0.1)
        inhibited = monotonic() - start
        deadline = job.request.cancel_by
        await until(lambda: frames)
        repeat = asyncio.create_task(r.cancel(1))
        await asyncio.sleep(0.05)
        assert job.request.cancel_by == deadline
        assert frames[0][0] - start < 0.25
        if hold > 3:
            await until(lambda: results)
            assert results[0][1]["reason"] == "storage"
            assert r.adapter.pending and r.adapter.reason() == "recovery"
            assert session.latest["A", 1] == results[0][1]
            info = await configuration.diagnostics(r.db, r.adapter.owner, r.adapter)
            assert info["pending_effect"]["episode"] == "A" and info["last_result"] == results[0][1]
            pending = await r.db.fetchone("SELECT number,phase,clip FROM sonos_effects")
            assert tuple(pending) == (1, "owned", "owned")
            refused = asyncio.create_task(r.send(r.request(episode="B", priority=10)))
        await asyncio.sleep(hold - (monotonic() - start))
    await asyncio.gather(close, repeat)
    if hold > 3:
        await refused
        assert session.latest["B", 1]["reason"] == "recovery"
    await until(lambda: not session.tasks)
    elapsed = results[0][0] - start
    final = session.latest["A", 1]
    logger.info(
        "SQLite %.2fs %s in ms: inhibit %.1f, player %.1f, first %s %.1f, settled %s %.1f",
        hold,
        reply,
        inhibited * 1000,
        (frames[0][0] - start) * 1000,
        results[0][1]["phase"],
        elapsed * 1000,
        final["phase"],
        (monotonic() - start) * 1000,
    )
    assert inhibited < 0.1 and elapsed < 3
    assert [opts for _, opts in frames] == [{"id": "owned"}]
    assert {event["op"] for event in r.saved} == {"play", "cancel", "close"}
    original = [event for event in r.saved if event["episode"] == "A"]
    assert all(event["number"] == 1 and event["session"] == session.session for event in original)
    assert results[-1][1] == final
    assert original[-1]["phase"] == final["phase"]
    assert json.loads((await r.db.fetchone("SELECT result FROM sonos_state"))["result"]) == r.saved[-1]
    await r.send(play)
    effect = await r.db.fetchone("SELECT phase,clip FROM sonos_effects")
    if reply == "dismissed":
        assert final["phase"] == "dismissed" and not effect and not r.adapter.pending
    else:
        assert final["phase"] == "unknown" and final["reason"] == ("cancel_unknown" if reply == "lost" else "status_unknown")
        assert tuple(effect) == ("cancelling", "owned")
        assert not any(event["phase"] == "dismissed" for event in r.saved)
        await r.adapter.disconnect()
        await r.adapter.connect()
        assert r.adapter.blocked
        await r.send(r.request(episode="B", priority=10))
        assert r.saved[-1]["reason"] == "recovery"
        r.device.initial = snapshot(("owned", "DISMISSED"))
        await r.adapter.recover(r.adapter.confirmation)
    assert r.player.calls.count("loadAudioClip") == r.player.calls.count("cancelAudioClip") == 1


@pytest.mark.parametrize("seconds, allowed", [(5, True), (5.2, False), (0.15, False)])
async def test_start_window_includes_allocation_wait(rig, seconds, allowed):
    r = rig
    r.device.after_load = (snapshot(("owned", "DONE")),)
    session = r.adapter.audio
    async with r.db.transaction():
        first = asyncio.create_task(r.send(r.request(episode="B")))
        await until(lambda: session.allocating)
        play = r.request(seconds=seconds, priority=10, volume=19)
        second = asyncio.create_task(r.send(play))
        await asyncio.sleep(0.4)
        assert not second.done()
    await asyncio.gather(first, second)
    await until(lambda: not session.tasks)
    result = session.latest["A", 1]
    await r.send(play)
    assert r.saved[-1] == result
    assert r.loads.count(19) == int(allowed)
    if allowed:
        assert result["number"] == 2 and result["phase"] == "done_without_active"
    else:
        assert result["number"] is None and result["reason"] == "expired"
        assert (await r.db.fetchone("SELECT number FROM sonos_state"))["number"] == 1


@pytest.mark.parametrize("limit", [2, 3])
@pytest.mark.parametrize("action", ["timely", "slow", "close", "cancel"])
async def test_repeat_must_start_before_idle_expiry(rig, monkeypatch, limit, action):
    r = rig
    session = r.adapter.audio
    monkeypatch.setattr(announcements, "LIMIT", limit)
    monkeypatch.setattr(announcements, "IDLE", 0.6)
    r.device.after_load = (snapshot(("owned", "DONE")),)
    await r.send(r.request())
    await until(lambda: not session.tasks)
    expiry = session.idle["A"]
    entered = asyncio.Event()
    release = asyncio.Event()
    read = r.adapter._read

    async def delayed_read():
        entered.set()
        await release.wait()
        return await read()

    monkeypatch.setattr(r.adapter, "_read", delayed_read)
    await r.send(r.request(2, volume=18))
    await asyncio.wait_for(entered.wait(), 1)
    assert session.full == (limit == 2)
    if action == "slow":
        await until(lambda: "A" in session.closed)
    elif action in ("close", "cancel"):
        await r.cancel(2 if action == "cancel" else None)
    release.set()
    await until(lambda: not session.tasks)
    assert r.loads == ([23, 18] if action == "timely" else [23])
    assert "cancelAudioClip" not in r.player.calls
    if action == "slow":
        assert session.latest["A", 2]["reason"] == "closed"
    if session.full:
        assert r.adapter.audio is not session and (expiry.cancelled() or action == "slow")
        await r.send({"v": 1, "session": session.session, "episode": "A", "op": "close"})
        assert r.saved[-1]["reason"] == "session"


@pytest.mark.parametrize(
    "phase, hold, dismissed",
    [("active", 0.25, True), ("active", 3.3, True), ("accepted", 3.3, True), ("cancel_accepted", 3.3, False)],
)
async def test_disarm_supersedes_progress_waiting_for_storage(rig, monkeypatch, phase, hold, dismissed):
    r = rig
    session = r.adapter.audio
    play = r.request()
    waiting = asyncio.Event()
    redelivered = asyncio.Event()
    locked = asyncio.Event()
    outcome = announcements.storage.outcome
    diagnostics = []

    async def pause_before_write(owner, result):
        if result["phase"] == phase:
            if waiting.is_set():
                redelivered.set()
            waiting.set()
            await locked.wait()
        await outcome(owner, result)

    async def observe(event):
        if event.binding_id == r.bindings["audio_status"].id:
            diagnostics.append(r.adapter.diagnostics()["last_result"])

    monkeypatch.setattr(announcements.storage, "outcome", pause_before_write)
    r.bus.subscribe(DataValueEvent, observe)
    if not dismissed:
        r.device.after_cancel = (snapshot(("foreign", "DISMISSED")),)
    await r.send(play)
    if phase == "cancel_accepted":
        await until(lambda: r.saved[-1]["phase"] == "active")
        close = asyncio.create_task(r.cancel())
    await asyncio.wait_for(waiting.wait(), 2)
    assert session.latest["A", 1]["phase"] == phase

    async with r.db.transaction():
        locked.set()  # Make this particular progress update wait on the real SQLite writer.
        await asyncio.sleep(0)
        if hold > 3:
            duplicate = asyncio.create_task(r.send(play))
            await asyncio.wait_for(redelivered.wait(), 1)
        if phase != "cancel_accepted":
            close = asyncio.create_task(r.cancel())
        await asyncio.sleep(hold)
        assert r.player.calls.count("cancelAudioClip") == 1
        assert not any(event["phase"] == phase for event in r.saved)
        if hold > 3:
            assert r.adapter.pending
            assert session.latest["A", 1]["reason"] == "storage"
            assert session.latest["A", 1] in r.saved
            assert r.adapter.diagnostics()["last_result"] == session.latest["A", 1]
            other = asyncio.create_task(r.send(r.request(episode="B")))
            await asyncio.sleep(0)

    await close
    if hold > 3:
        await asyncio.gather(duplicate, other)
        assert any(event.get("episode") == "B" and event["reason"] == "recovery" for event in r.saved)
    await until(lambda: not session.tasks)
    assert any(event["op"] == "close" and event["episode"] == "A" for event in r.saved)
    expected = ["received"] if phase == "accepted" else ["received", "accepted"]
    if phase == "cancel_accepted":
        expected.append("active")
    expected.extend(["unknown"] if hold > 3 else ["active", "cancel_accepted"])
    expected.append("dismissed" if dismissed else "unknown")
    for source in (r.saved, diagnostics):
        events = [e for e in source if e["episode"] == "A" and e["op"] == "play"]
        assert [e["phase"] for e in events] == expected
        assert events[-1] == session.latest["A", 1]
    logger.info("Delayed %s, %.2fs, play sequence %s", phase, hold, expected)
    assert r.adapter.pending == (not dismissed)
    if not dismissed:
        assert session.latest["A", 1]["reason"] == "status_unknown"
        await r.adapter.disconnect()
        await r.adapter.connect()
        assert r.adapter.blocked
        await r.send(play)
        assert r.saved[-1]["reason"] == "session"
    else:
        await r.send(play)
        assert r.saved[-1]["phase"] == "dismissed"
    assert r.player.calls.count("loadAudioClip") == 1
    assert [options for command, options in r.player.clips if command["command"] == "cancelAudioClip"] == [{"id": "owned"}]
