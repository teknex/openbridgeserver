"""Saved Sonos receipt waits across clean OBS lifespans in separate processes."""

import asyncio
import json
import logging
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from time import monotonic

import httpx
import pytest
import pytest_asyncio
from asgi_lifespan import LifespanManager
from sonos_websocket import exception

from obs import audio, config
from obs.adapters.registry import get_instance_by_id
from obs.adapters.sonos.contract import Cancel, Close
from obs.admin_cli import create_first_owner
from obs.core.event_bus import DataValueEvent, EventBus
from obs.db.database import Database, get_db
from obs.logic import manager
from obs.main import create_app
from tests.integration.test_sonos_adapter_api import _api, _receipt_graph, _receipt_targets
from tests.sonos_player import (
    CONFIG,
    OTHER,
    PLAYER,
    AudioPlayer,
    loopback_player,
    snapshot,
    synthetic_player,  # noqa: F401
    until,
)
from tests.sonos_sheet import Press
from tests.unit.test_audio_http import listener

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not hasattr(exception, "SonosCommandOutcomeUnknown"), reason="Requires the pinned client"),
]

MEDIA = (b"\xff\xfb\x94\xc0" + bytes(380)) * 60


async def _download(options):
    async with httpx.AsyncClient(trust_env=False) as http:
        response = await http.get(options["streamUrl"])
        assert response.status_code == 200 and response.content == MEDIA


async def _install(api, points):
    db = get_db()
    async with db.transaction():
        mid = (await audio.add(db, "Chime", MEDIA))["media_id"]
    payload = {"name": "Studio", "adapter_type": "SONOS", "config": CONFIG | {"playback": "native"}, "enabled": True}
    owner = (await api("POST", "adapters/instances", payload, 201))["id"]
    for name in ("trigger", "alarm", "audio_request", "audio_cancel", "audio_status", "audio_ready"):
        points[name] = (await api("POST", "datapoints/", {"name": name, "data_type": "STRING"}, 201))["id"]
        if name.startswith("audio_"):
            direction = "DEST" if name in ("audio_request", "audio_cancel") else "SOURCE"
            binding = {"adapter_instance_id": owner, "direction": direction, "config": {"metric": name}}
            await api("POST", f"datapoints/{points[name]}/bindings", binding, 201)

    # Apply the countdown inputs before this same sheet writes to the adapter.
    flow = _receipt_graph(points["trigger"], points["audio_status"], points["alarm"], outputs=points)
    assert not (await api("POST", "logic/graphs/validate", flow))["warnings"]
    sheet = {"name": "Studio receipts", "flow_data": flow, "enabled": True}
    graph = (await api("POST", "logic/graphs", sheet, 201))["id"]
    assert (await api("GET", f"logic/graphs/{graph}/run-preflight"))["allowed"]
    return owner, mid, graph, sheet


@dataclass
class _Trace:
    """Observe from before startup through shutdown, dropping only the selected commands or replies."""

    points: dict
    loss: str
    alarms: list = field(default_factory=list)
    writes: list = field(default_factory=list)
    controls: list = field(default_factory=list)
    control_replies: list = field(default_factory=list)
    replies: list = field(default_factory=list)
    withheld: list = field(default_factory=list)
    serial: int = 0
    submitted: float = 0
    receipt: float | None = None

    def drop(self, event):
        dp = str(event.datapoint_id)
        if dp == self.points.get("alarm"):
            self.alarms.append((event.value, manager._countdown_now()))
        elif dp == self.points.get("trigger"):
            # Capture first delivery only. An identical repeat cannot refresh this clock.
            serial = json.loads(event.value)["serial"]
            if serial != self.serial:
                self.serial = serial
                self.submitted = monotonic()
        elif dp == self.points.get("audio_request"):
            req = json.loads(event.value)
            self.writes.append((req["episode"], req["order"]))
            return self.loss == "command" and self.writes[-1] == ("A", 1)
        elif dp == self.points.get("audio_cancel"):
            self.controls.append(json.loads(event.value))
        elif dp == self.points.get("audio_status") and event.source_adapter == "SONOS":
            result = json.loads(event.value)
            if result["op"] != "play":
                self.control_replies.append((result["episode"], result["op"], result["phase"]))
                return self.loss == "both"
            key = result["episode"], result["order"]
            if self.loss == "feedback" and key == ("A", 1) or self.loss == "both" and key in (("A", 1), ("B", 1)):
                self.withheld.append(result["phase"])
                return True
            if self.receipt is None:
                self.receipt = monotonic() - self.submitted
            self.replies.append((key, result["phase"]))
        return False


async def _ready_session(api, owner, points):
    # The previous session can still be cached while the new poll is publishing.
    adapter = get_instance_by_id(owner)
    async with asyncio.timeout(3):
        while True:
            sample = await api("GET", f"datapoints/{points['audio_ready']}/value")
            ready = json.loads(sample["value"]) if sample.get("value") else {}
            if ready.get("ready") and ready["session"] == adapter.audio.session:
                return adapter, ready["session"]
            await asyncio.sleep(0.01)


async def _exercise(api, trace, saved, restart, player, patch):
    points = trace.points
    if saved:
        owner, mid, graph, sessions = saved
    else:
        owner, mid, graph, sheet = await _install(api, points)

    adapter, session = await _ready_session(api, owner, points)

    async def write(name, value):
        await api("POST", f"datapoints/{points[name]}/value", {"value": json.dumps(value)}, 204)

    async def play(episode, serial):
        order = serial if episode == "A" else 1
        press = Press(
            serial=serial,
            first=1 if episode == "A" else serial,
            session=session,
            episode=episode,
            at=datetime.now(UTC),
            volume=22 if serial == 2 else 21,
            media_id=mid,
            priority=1,
        )
        await write("trigger", press.trigger())
        await write("trigger", press.trigger())  # redelivery must never reach the command datapoint
        if episode == "A" and order == 1 and trace.loss == "command":
            return
        # last_result is set before the final status has reached the sheet.
        await until(
            lambda: (
                adapter.last_result
                and adapter.last_result.get("episode") == episode
                and adapter.last_result.get("order") == order
                and adapter.last_result["phase"] == "done"
                and not adapter.audio.tasks
            )
        )

    def loads():
        return [data["volume"] for header, data in player.clips if header["command"] == "loadAudioClip"]

    two = trace.loss == "both"
    pending = {"wait1": 1001, "wait2": 1001.12, "wait3": 1001.2, "wait4": 1001.25} if two else {"wait1": 1001}
    if saved:
        assert session not in sessions.values()
        if restart == "resume":
            assert _receipt_targets(graph) == pending
            assert not trace.alarms
            # Only start the real clock after observing the restored half-second.
            start = monotonic()
            patch.setattr(manager, "_countdown_now", lambda: 1000.5 + (monotonic() - start))
        await until(lambda: len(trace.alarms) >= len(pending))
        for label, issued in trace.alarms:
            item = json.loads(label)
            deadline = {"cancel": 1001.2, "close": 1001.25}.get(item["op"], 1001 if item["episode"] == "A" else 1001.12)
            assert issued >= deadline
        assert not _receipt_targets(graph)
        assert not trace.writes and not loads() and not trace.replies
        await write("audio_status", {"session": sessions["A"], "episode": "A", "order": 1, "op": "play", "phase": "done"})
        await play("C", 5 if two else 3)
        assert not _receipt_targets(graph)
        assert loads() == [21]
        return None

    sessions = {"A": session}
    await play("A", 1)
    assert _receipt_targets(graph) == {"wait1": 1001}
    if two:
        if restart == "overdue":
            # Rotate the live adapter between A/1 and B/1, keeping the caller up.
            await api("POST", f"adapters/instances/{owner}/restart")
            adapter, session = await _ready_session(api, owner, points)
            assert session != sessions["A"]
        sessions["B"] = session
    patch.setattr(manager, "_countdown_now", lambda: 1000.12)
    await play("B" if two else "A", 2)
    assert loads() == ([22] if trace.loss == "command" else [21, 22])
    if two:
        # Both loads have finished, but the caller lacks all play evidence.
        cancel = Cancel(v=1, session=session, episode="B", order=1, op="cancel").model_dump()
        close = Close(v=1, session=session, episode="B", op="close").model_dump()
        patch.setattr(manager, "_countdown_now", lambda: 1000.2)
        await write("trigger", cancel | {"serial": 3})
        patch.setattr(manager, "_countdown_now", lambda: 1000.25)
        await write("trigger", close | {"serial": 4})
        await until(lambda: len(trace.control_replies) == 2)
        assert trace.controls == [cancel, close]
        assert trace.control_replies == [("B", "cancel", "done"), ("B", "close", "closed")]
    for change in ({"op": "cancel"}, {"episode": "D"}, {"session": "0" * 32}, {"order": 3}):
        await write("audio_status", {"session": session, "episode": "A", "order": 1, "op": "play", "phase": "done"} | change)
    assert _receipt_targets(graph) == pending
    await api("PUT", f"logic/graphs/{graph}", sheet | {"name": "Renamed receipts"})
    assert _receipt_targets(graph) == pending and not trace.alarms
    return owner, mid, graph, sessions


async def _boot(path, port, loss, restart, points, saved):
    db_path = str(path / "obs.db")
    if not saved:
        db = Database(db_path)
        await db.connect()
        await db.disconnect()
        create_first_owner(db_path, username="admin", password="integration-test-password", backup=False)

    trace = _Trace(points, loss)
    publish = EventBus.publish

    async def observe(bus, event):
        if isinstance(event, DataValueEvent) and trace.drop(event):
            return
        await publish(bus, event)

    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("OBS_CONFIG", str(path / "no-config.yaml"))
        settings = config.Settings(
            server={"log_level": "WARNING"},
            database={"path": db_path},
            mqtt={"host": "127.0.0.1", "port": port},
            security={"jwt_secret": "integration-test-secret-32-chars-xx", "url_target_allowlist_path": str(path / "targets.yaml")},
            mosquitto={"passwd_file": str(path / "passwd")},
            update_check={"enabled": False},
            telemetry={"enabled": False},
        )
        config.override_settings(settings)
        patch.setattr(EventBus, "publish", observe)
        # A deterministic outage, independent of process launch and migration time.
        now = {"resume": 1000.5, "overdue": 1002.0}[restart] if saved else 1000.0
        patch.setattr(manager, "_countdown_now", lambda: now)
        patch.setattr(manager, "_countdown_wall_offset", lambda: 1700000000.0)
        app = create_app()
        async with loopback_player(patch) as player, listener(app) as base:
            settings.audio = config.AudioSettings(base_url=base, allowed_networks=["127.0.0.0/8"])
            device = AudioPlayer(player)
            device.after_load = (snapshot(("owned", "ACTIVE"), ("owned", "DONE")),)
            device.recording = _download
            async with LifespanManager(app) as lifespan, httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=base) as client:
                try:
                    login = await client.post("/api/v1/auth/login", json={"username": "admin", "password": "integration-test-password"})
                    api = _api(client, {"Authorization": "Bearer " + login.json()["access_token"]})
                    result = await _exercise(api, trace, saved, restart, player, patch)
                except BaseException:
                    # LifespanManager skips shutdown on errors, leaving SQLite threads alive.
                    await lifespan.shutdown()
                    raise
            two = loss == "both"
            expected = (
                [{"player": PLAYER, "session": scope, "episode": ep, "op": "play", "order": 1} for ep, scope in saved[3].items()] if saved else []
            )
            if two and saved:
                scope = {"player": PLAYER, "session": saved[3]["B"], "episode": "B"}
                expected.extend([scope | {"op": "cancel", "order": 1}, scope | {"op": "close", "order": None}])
            assert len(trace.controls) == len(trace.control_replies) == (2 if two and not saved else 0)
            alarms = [json.loads(label) for label, _ in trace.alarms]
            assert len(alarms) == len(expected) and all(item in alarms for item in expected), trace.alarms
            assert trace.writes == ([("C", 1)] if saved else [("A", 1), ("B", 1) if two else ("A", 2)])
            assert player.calls.count("loadAudioClip") == (1 if saved or loss == "command" else 2)
            assert "cancelAudioClip" not in player.calls
            success = ("C", 1) if saved else ("A", 2)
            phases = ["received", "accepted", "active", "done"]
            if two and not saved:
                assert trace.withheld == phases * 2 and not trace.replies and trace.receipt is None
            else:
                assert trace.replies == [(success, phase) for phase in phases], trace.replies
                assert trace.withheld == (phases if not saved and loss == "feedback" else [])
                assert trace.receipt is not None and 0 <= trace.receipt <= 1, trace.receipt
            return points, result, trace.receipt


def _run_boot(*args):
    return asyncio.run(_boot(*args))


@pytest.mark.parametrize("loss", ["command", "feedback", "both"])
@pytest.mark.parametrize("restart", ["resume", "overdue"])
def test_receipt_restart(tmp_path, mosquitto_port, loss, restart):
    args = tmp_path, mosquitto_port, loss, restart
    with ProcessPoolExecutor(1, mp_context=multiprocessing.get_context("spawn")) as worker:
        points, saved, first = worker.submit(_run_boot, *args, {}, None).result()
    with ProcessPoolExecutor(1, mp_context=multiprocessing.get_context("spawn")) as worker:
        _, _, fresh = worker.submit(_run_boot, *args, points, saved).result()
    if first is not None:
        logging.getLogger(__name__).info("Receipt from trigger publication to feedback in ms: A/2 %.1f, C/1 %.1f", first * 1000, fresh * 1000)


@pytest_asyncio.fixture(loop_scope="function")
async def routed_sheet(client, auth_headers, player, monkeypatch):
    api = _api(client, auth_headers)
    points = {}
    device = AudioPlayer(player)
    device.recording = _download
    async with listener(create_app()) as base:
        monkeypatch.setattr(config.get_settings(), "audio", config.AudioSettings(base_url=base, allowed_networks=["127.0.0.0/8"]))
        owner, mid, graph, sheet = await _install(api, points)
        try:
            adapter, session = await _ready_session(api, owner, points)

            async def emit(payload):
                await api("POST", f"datapoints/{points['trigger']}/value", {"value": json.dumps(payload)}, 204)

            press = Press(serial=1, first=1, session=session, episode="A", at=datetime.now(UTC), volume=20, media_id=mid, priority=1)
            yield api, points, graph, sheet, adapter, device, press, emit
        finally:
            await api("DELETE", f"logic/graphs/{graph}", status=204)
            await api("DELETE", f"adapters/instances/{owner}", status=204)
            for dp in points.values():
                await api("DELETE", f"datapoints/{dp}", status=204)
            await get_db().execute_and_commit("DELETE FROM audio_clips WHERE media_id=?", (mid,))
            audio.clear_links()


async def test_controls_through_saved_sheet(routed_sheet, player):
    """A stale close must never cancel another episode. Cancel A/1 exactly once."""
    api, _, graph, sheet, adapter, _, press, emit = routed_sheet
    session = press.session
    await emit(press.trigger())
    await until(lambda: adapter.last_result and adapter.last_result["phase"] == "active")
    await api("PUT", f"logic/graphs/{graph}", sheet)
    await emit(press.trigger())
    other = Close(v=1, session=session, episode="B", op="close")
    await emit(other.model_dump() | {"serial": 2})
    await until(lambda: adapter.last_result["phase"] == "closed")
    assert adapter.audio.active and "cancelAudioClip" not in player.calls
    cancel = Cancel(v=1, session=session, episode="A", op="cancel", order=1)
    await emit(cancel.model_dump() | {"serial": 3})
    await until(lambda: not adapter.audio.tasks)
    assert adapter.last_result["phase"] == "dismissed"
    await emit(cancel.model_dump() | {"serial": 3})
    await emit(press.trigger())
    assert player.calls.count("loadAudioClip") == player.calls.count("cancelAudioClip") == 1
    assert not _receipt_targets(graph)


@pytest.mark.parametrize("op", ["cancel", "close"])
@pytest.mark.parametrize("delayed", [False, True], ids=["owned", "before_play"])
async def test_routed_disarm_under_pressure(routed_sheet, player, monkeypatch, op, delayed):
    """Delay A or its feedback at the event bus. Keep both play waits running."""
    _, points, graph, _, adapter, device, press, emit = routed_sheet
    session = press.session
    publish = EventBus.publish
    held = []
    results = []
    alarms = []
    writes = []
    device.after_cancel = (snapshot(("foreign", "DISMISSED")),)

    async def observe(bus, event):
        if isinstance(event, DataValueEvent):
            dp = str(event.datapoint_id)
            if dp == points["audio_request"] and delayed and json.loads(event.value)["episode"] == "A":
                held.append((bus, event))
                return
            if dp == points["audio_status"] and event.source_adapter == "SONOS":
                item = json.loads(event.value)
                results.append(item)
                if item["episode"] in ("A", "B") and (item["op"] == "play" or delayed):
                    return
            if dp == points["alarm"]:
                alarms.append(json.loads(event.value))
        await publish(bus, event)

    write = adapter.write
    cancel_command = adapter.audio.cancel
    inhibited = []

    async def timed_cancel(item):
        result = await cancel_command(item)
        # Upper bound including the pending-effect write, before status publication.
        inhibited.append(monotonic())
        return result

    async def timed_write(binding, value):
        if binding.config["metric"] == "audio_cancel":
            writes.append((json.loads(value), monotonic()))
        await write(binding, value)

    monkeypatch.setattr(EventBus, "publish", observe)
    monkeypatch.setattr(adapter, "write", timed_write)
    monkeypatch.setattr(adapter.audio, "cancel", timed_cancel)
    await emit(press.trigger())
    if not delayed:
        await until(lambda: results and results[-1]["phase"] == "active")
    await emit(press.model_copy(update={"serial": 2, "first": 2, "episode": "B"}).trigger())
    await until(lambda: results and results[-1]["phase"] == ("active" if delayed else "busy"))
    original = _receipt_targets(graph)
    assert set(original) == {"wait1", "wait2"}
    cancel = Cancel(v=1, session=session, episode="A", op="cancel", order=1).model_dump()
    close = Close(v=1, session=session, episode="A", op="close").model_dump()
    first, second = (cancel, close) if op == "cancel" else (close, cancel)
    started = monotonic()
    await emit(first | {"serial": 3})
    await until(lambda: inhibited)
    if op == "cancel":
        assert (("A", 1) in adapter.audio.cancelled) == delayed
    else:
        assert "A" in adapter.audio.closed
    assert writes[0][0] == first
    received = writes[0][1]
    assert inhibited[0] - received < 0.1
    job = adapter.audio.active
    assert job.play.episode == ("B" if delayed else "A")
    assert job.request.cancel.is_set() != delayed
    if delayed:
        # Release the original command once, before the second disarm can mask a failure.
        assert len(held) == 1
        await publish(*held[0])
        await until(lambda: results[-1]["phase"] == "skipped")
        assert results[-1]["reason"] == ("cancelled" if op == "cancel" else "closed")
    await emit(second | {"serial": 4})
    await emit(second | {"serial": 4})
    await until(lambda: len(inhibited) >= 2)
    assert original.items() <= _receipt_targets(graph).items()
    if delayed:
        # Both control receipts are missing. A new control must still reach B.
        assert not job.request.cancel.is_set() and "cancelAudioClip" not in player.calls
        assert len(_receipt_targets(graph)) == 4
        stop_b = Close(v=1, session=session, episode="B", op="close").model_dump()
        await emit(stop_b | {"serial": 5})
        await until(lambda: len(inhibited) >= 3)
        assert job.request.cancel.is_set()
        received = writes[2][1]
    await until(lambda: any(r["phase"] == "cancel_accepted" for r in results))
    assert adapter.audio.active is job and not job.stopped.is_set()
    await device.socket.send_json(snapshot(("owned", "DISMISSED")))
    await until(lambda: not adapter.audio.tasks)
    elapsed = monotonic() - received
    assert results[-1]["phase"] == "dismissed" and results[-1]["episode"] == job.play.episode
    assert elapsed < 3
    assert [d for h, d in player.clips if h["command"] == "cancelAudioClip"] == [{"id": "owned"}]
    assert player.calls.count("loadAudioClip") == 1
    assert [doc for doc, _ in writes] == [first, second] + ([stop_b] if delayed else [])
    worst = max(end - start for (_, start), end in zip(writes, inhibited, strict=True))
    assert worst < 0.1
    logging.getLogger(__name__).info(
        "Disarm %s delayed=%s in ms: first trigger to adapter %.1f, worst adapter to inhibit %.1f, owned cleanup %.1f",
        op,
        delayed,
        (writes[0][1] - started) * 1000,
        worst * 1000,
        elapsed * 1000,
    )
    await until(lambda: not _receipt_targets(graph) and len(alarms) >= (5 if delayed else 2))
    expected = [("A", "play"), ("B", "play")]
    if delayed:
        assert alarms[0]["reason"] == "receipt_untracked"
        expected.extend([("A", "cancel"), ("A", "close"), ("B", "close")])
    assert sorted((a["episode"], a["op"]) for a in alarms) == sorted(expected)


@pytest.mark.parametrize("end", ["done", "dismissed", "unknown"])
async def test_late_cancel_reports_play_evidence_as_control(routed_sheet, player, end):
    api, points, graph, _, adapter, device, press, emit = routed_sheet
    await emit(press.trigger())
    await until(lambda: adapter.last_result and adapter.last_result["phase"] == "active")
    control = Cancel(v=1, session=press.session, episode="A", order=1, op="cancel").model_dump()
    if end == "done":
        await device.socket.send_json(snapshot(("owned", "DONE")))
    else:
        if end == "unknown":
            device.cancel, device.after_cancel = "close", ()
        await emit(control | {"serial": 2})
    await until(lambda: not adapter.audio.tasks)
    previous = adapter.last_result
    assert previous["phase"] == end and previous["op"] == "play"
    await emit(control | {"serial": 3})
    await until(lambda: adapter.last_result["op"] == "cancel" and not _receipt_targets(graph))
    status = json.loads((await api("GET", f"datapoints/{points['audio_status']}/value"))["value"])
    info = (await api("GET", "adapters/instances/" + adapter.owner))["sonos"]
    assert info["last_result"] == status == previous | {"op": "cancel", "time": status["time"]}
    assert adapter.audio.latest["A", 1] == previous
    assert info["pending"] == (end == "unknown")
    if end == "unknown":
        assert status["reason"] == "cancel_unknown"
        assert info["pending_effect"]["phase"] == "cancelling"
        assert "owned" not in json.dumps(info)
        # A fresh terminal snapshot permits explicit recovery. Removing the instance
        # alone would deliberately leave the player fenced for the next owner.
        device.initial = snapshot(("owned", "DISMISSED"))
        await api("POST", f"adapters/instances/{adapter.owner}/sonos/recover", {"confirmation": info["confirmation"]})
    assert player.calls.count("loadAudioClip") == 1
    assert [opts for h, opts in player.clips if h["command"] == "cancelAudioClip"] == ([] if end == "done" else [{"id": "owned"}])


async def test_pending_effect_survives_refusal_restart_and_failed_recovery(routed_sheet, player, client, auth_headers):
    from tests.integration.test_adapters_instances import _create_non_admin_headers

    api, points, _, _, adapter, device, press, emit = routed_sheet
    route = "adapters/instances/" + adapter.owner
    device.load, device.after_load = "close", ()
    await emit(press.trigger())
    await until(lambda: adapter.blocked and not adapter.audio.tasks)
    assert adapter.last_result["reason"] == "load_unknown"
    expected = {"player": PLAYER, "session": press.session, "episode": "A", "order": 1, "number": 1, "phase": "loading"}
    before = (await api("GET", route))["sonos"]
    assert before["pending_effect"] == expected
    await emit(press.model_copy(update={"episode": "B", "serial": 2, "first": 2}).trigger())
    await until(lambda: adapter.last_result["reason"] == "recovery")
    await api("POST", route + "/restart")
    new = get_instance_by_id(adapter.owner)
    await until(lambda: new.admitting and new.blocked)
    details = (await api("GET", route))["sonos"]
    assert details["pending"] and details["pending_effect"] == expected
    listing = await api("GET", "adapters/instances")
    assert next(row for row in listing if row["id"] == adapter.owner)["sonos"]["pending_effect"] == expected
    assert details["last_result"]["episode"] == "B" and details["last_result"]["reason"] == "recovery"
    assert press.media_id not in json.dumps(details) and "token=" not in json.dumps(details)
    recover = route + "/sonos/recover"
    confirmation = {"confirmation": details["confirmation"]}
    name, headers = await _create_non_admin_headers(client, auth_headers)
    grant = f"/api/v1/authz/principals/user/{name}/grants"
    for role in ("guest", "operator"):
        etag = (await client.get(grant, headers=auth_headers)).headers["etag"]
        permission = {"node_type": "adapter_instance", "node_id": adapter.owner, "role": role, "effect": "allow"}
        assert (await client.put(grant, headers=auth_headers | {"If-Match": etag}, json={"grants": [permission]})).status_code == 200
        limited = _api(client, headers)
        assert (await limited("GET", route)).get("sonos") is None
        listing = await limited("GET", "adapters/instances")
        assert next(row for row in listing if row["id"] == adapter.owner).get("sonos") is None
        await limited("POST", recover, confirmation, 403)
    await api("POST", recover, {"confirmation": before["confirmation"]}, 409)
    player.uid = OTHER
    await api("POST", recover, confirmation, 409)
    player.uid = PLAYER
    device.initial = snapshot(("foreign", "ACTIVE"))
    await api("POST", recover, confirmation, 409)
    assert (await api("GET", route))["sonos"]["pending_effect"] == expected
    device.initial = snapshot(("foreign", "DONE"))
    result = await api("POST", recover, confirmation)
    assert not result["pending"] and not result.get("pending_effect")
    assert not (await api("GET", route))["sonos"].get("pending_effect")
    assert player.calls.count("loadAudioClip") == 1 and "cancelAudioClip" not in player.calls
    device.load = ({"success": True}, {"id": "fresh"})
    device.after_load = (snapshot(("fresh", "ACTIVE"), ("fresh", "DONE")),)
    _, session = await _ready_session(api, adapter.owner, points)
    assert session != press.session
    await emit(press.model_copy(update={"serial": 3, "first": 3}).trigger())
    fresh = press.model_copy(update={"session": session, "serial": 4, "first": 4, "episode": "C", "at": datetime.now(UTC)})
    await emit(fresh.trigger())
    await emit(fresh.trigger())
    await until(lambda: new.last_result["phase"] == "done")
    assert new.last_result["number"] == 2 and new.last_result["episode"] == "C"
    assert player.calls.count("loadAudioClip") == 2 and "cancelAudioClip" not in player.calls
