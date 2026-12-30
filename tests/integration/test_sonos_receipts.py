"""Saved Sonos receipt waits across clean OBS lifespans in separate processes."""

import asyncio
import json
import logging
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from time import monotonic

import httpx
import pytest
from asgi_lifespan import LifespanManager
from sonos_websocket import exception

from obs import audio, config
from obs.adapters.registry import get_instance_by_id
from obs.admin_cli import create_first_owner
from obs.core.event_bus import DataValueEvent, EventBus
from obs.db.database import Database, get_db
from obs.logic import manager
from obs.main import create_app
from tests.integration.test_sonos_adapter_api import _api, _receipt_graph, _receipt_targets
from tests.sonos_player import CONFIG, AudioPlayer, loopback_player, snapshot, until
from tests.unit.conftest import edge, node
from tests.unit.test_audio_http import listener

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not hasattr(exception, "SonosCommandOutcomeUnknown"), reason="Requires the pinned client"),
]

MEDIA = (b"\xff\xfb\x94\xc0" + bytes(380)) * 60


async def _install(api, points):
    db = get_db()
    async with db.transaction():
        mid = (await audio.add(db, "Chime", MEDIA))["media_id"]
    payload = {"name": "Studio", "adapter_type": "SONOS", "config": CONFIG | {"playback": "native"}, "enabled": True}
    owner = (await api("POST", "adapters/instances", payload, 201))["id"]
    for name in ("trigger", "alarm", "audio_request", "audio_status", "audio_ready"):
        points[name] = (await api("POST", "datapoints/", {"name": name, "data_type": "STRING"}, 201))["id"]
        if name.startswith("audio_"):
            direction = "DEST" if name == "audio_request" else "SOURCE"
            binding = {"adapter_instance_id": owner, "direction": direction, "config": {"metric": name}}
            await api("POST", f"datapoints/{points[name]}/bindings", binding, 201)

    # Apply the countdown inputs before this same sheet writes to the adapter.
    flow = _receipt_graph(points["trigger"], points["audio_status"], points["alarm"])
    flow["nodes"].append(node("issue", "datapoint_write", {"datapoint_id": points["audio_request"]}))
    flow["nodes"][-1]["position"] = {"x": 1500, "y": 0}
    pulse = edge("send", "issue", "changed", "trigger") | {"id": "pulse"}
    flow["edges"].extend([edge("send", "issue", "value", "value"), pulse])
    assert not (await api("POST", "logic/graphs/validate", flow))["warnings"]
    sheet = {"name": "Studio receipts", "flow_data": flow, "enabled": True}
    graph = (await api("POST", "logic/graphs", sheet, 201))["id"]
    assert (await api("GET", f"logic/graphs/{graph}/run-preflight"))["allowed"]
    return owner, mid, graph, sheet


@dataclass
class _Trace:
    """Observe from before startup through shutdown, dropping only the selected A/1 traffic."""

    points: dict
    loss: str
    alarms: list = field(default_factory=list)
    writes: list = field(default_factory=list)
    replies: list = field(default_factory=list)
    withheld: list = field(default_factory=list)
    submitted: float = 0
    receipt: float | None = None

    def drop(self, event):
        dp = str(event.datapoint_id)
        if dp == self.points.get("alarm"):
            self.alarms.append((event.value, manager._countdown_now()))
        elif dp == self.points.get("trigger"):
            self.submitted = monotonic()
        elif dp == self.points.get("audio_request"):
            req = json.loads(event.value)
            self.writes.append((req["episode"], req["order"]))
            return self.loss == "command" and self.writes[-1] == ("A", 1)
        elif dp == self.points.get("audio_status") and event.source_adapter == "SONOS":
            result = json.loads(event.value)
            key = result["episode"], result["order"]
            if self.loss == "feedback" and key == ("A", 1):
                self.withheld.append(result["phase"])
                return True
            if self.receipt is None:
                self.receipt = monotonic() - self.submitted
            self.replies.append((key, result["phase"]))
        return False


async def _exercise(api, trace, saved, restart, player, patch):
    points = trace.points
    if saved:
        owner, mid, graph, old_session = saved
    else:
        owner, mid, graph, sheet = await _install(api, points)
    adapter = get_instance_by_id(owner)
    await until(lambda: adapter.reason() == "ready")
    ready = await api("GET", f"datapoints/{points['audio_ready']}/value")
    session = json.loads(ready["value"])["session"]

    async def write(name, value):
        await api("POST", f"datapoints/{points[name]}/value", {"value": json.dumps(value)}, 204)

    async def play(episode, order):
        request = {
            "v": 1,
            "session": session,
            "episode": episode,
            "order": order,
            "start_by": (datetime.now(UTC) + timedelta(seconds=3)).isoformat().replace("+00:00", "Z"),
            "volume": 20 + order,
            "media_id": mid,
            "priority": 1,
        }
        await write("trigger", request)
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

    if saved:
        assert session != old_session
        if restart == "resume":
            assert _receipt_targets(graph) == {"wait1": 1001}
            assert not trace.alarms
            # Only start the real clock after observing the restored half-second.
            start = monotonic()
            patch.setattr(manager, "_countdown_now", lambda: 1000.5 + (monotonic() - start))
        await until(lambda: trace.alarms)
        assert trace.alarms[0][1] >= 1001 and not _receipt_targets(graph)
        assert not trace.writes and not loads() and not trace.replies
        await write("audio_status", {"session": old_session, "episode": "A", "order": 1, "op": "play", "phase": "done"})
        await play("C", 1)
        assert not _receipt_targets(graph)
        assert loads() == [21]
        return None

    await play("A", 1)
    assert _receipt_targets(graph) == {"wait1": 1001}
    patch.setattr(manager, "_countdown_now", lambda: 1000.25)
    await play("A", 2)
    assert loads() == ([22] if trace.loss == "command" else [21, 22])
    for change in ({"op": "cancel"}, {"episode": "B"}, {"session": "0" * 32}, {"order": 3}):
        await write("audio_status", {"session": session, "episode": "A", "order": 1, "op": "play", "phase": "done"} | change)
    assert _receipt_targets(graph) == {"wait1": 1001}
    await api("PUT", f"logic/graphs/{graph}", sheet | {"name": "Renamed receipts"})
    assert _receipt_targets(graph) == {"wait1": 1001} and not trace.alarms
    return owner, mid, graph, session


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

    async def download(options):
        async with httpx.AsyncClient(trust_env=False) as http:
            response = await http.get(options["streamUrl"])
            assert response.status_code == 200 and response.content == MEDIA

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
            device.recording = download
            async with LifespanManager(app) as lifespan, httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=base) as client:
                try:
                    login = await client.post("/api/v1/auth/login", json={"username": "admin", "password": "integration-test-password"})
                    api = _api(client, {"Authorization": "Bearer " + login.json()["access_token"]})
                    result = await _exercise(api, trace, saved, restart, player, patch)
                except BaseException:
                    # LifespanManager skips shutdown on errors, leaving SQLite threads alive.
                    await lifespan.shutdown()
                    raise
            assert [label for label, _ in trace.alarms] == (["Studio A/1"] if saved else [])
            assert trace.writes == ([("C", 1)] if saved else [("A", 1), ("A", 2)])
            assert player.calls.count("loadAudioClip") == (1 if saved or loss == "command" else 2)
            assert "cancelAudioClip" not in player.calls
            success = ("C", 1) if saved else ("A", 2)
            phases = ["received", "accepted", "active", "done"]
            assert trace.replies == [(success, phase) for phase in phases], trace.replies
            assert trace.withheld == (phases if not saved and loss == "feedback" else [])
            assert trace.receipt is not None and 0 <= trace.receipt <= 1, trace.receipt
            return points, result, trace.receipt


def _run_boot(*args):
    return asyncio.run(_boot(*args))


@pytest.mark.parametrize("loss", ["command", "feedback"])
@pytest.mark.parametrize("restart", ["resume", "overdue"])
def test_receipt_restart(tmp_path, mosquitto_port, loss, restart):
    args = tmp_path, mosquitto_port, loss, restart
    with ProcessPoolExecutor(1, mp_context=multiprocessing.get_context("spawn")) as worker:
        points, saved, first = worker.submit(_run_boot, *args, {}, None).result()
    with ProcessPoolExecutor(1, mp_context=multiprocessing.get_context("spawn")) as worker:
        _, _, fresh = worker.submit(_run_boot, *args, points, saved).result()
    logging.getLogger(__name__).info("Receipt from trigger publication to feedback in ms: A/2 %.1f, C/1 %.1f", first * 1000, fresh * 1000)
