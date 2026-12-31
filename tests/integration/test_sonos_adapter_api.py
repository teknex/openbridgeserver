"""Local Sonos through normal instance, binding and value routes with a disposable broker."""

import uuid

import pytest
from sonos_websocket import exception

from obs.adapters.registry import get_instance_by_id
from obs.core.event_bus import DataValueEvent, get_event_bus
from tests.integration.conftest import assert_datapoint_shape, assert_value_out_shape
from tests.sonos_player import CONFIG, OTHER, PLAYER, AudioPlayer, snapshot, synthetic_player, until  # noqa: F401
from tests.sonos_sheet import receipt_graph as _receipt_graph

pytestmark = pytest.mark.integration


@pytest.fixture
def api(client, auth_headers):
    return _api(client, auth_headers)


def _api(client, auth_headers):
    async def request(method, path, body=None, status=200):
        result = await client.request(method, f"/api/v1/{path}", headers=auth_headers, json=body)
        assert result.status_code == status, result.text
        return result.json() if result.content else None

    return request


async def test_local_player_bindings(api, player):
    expected = {
        "available": ("BOOLEAN", True),
        "transport": ("STRING", "PLAYING"),
        "volume": ("INTEGER", 24),
        "mute": ("BOOLEAN", False),
        "group_members": ("STRING", f"{PLAYER},{OTHER}"),
        "audio_clip": ("STRING", "supported"),
    }

    schema = await api("GET", "adapters/SONOS/schema")
    assert set(schema["required"]) == {"host", "player_id"}
    schema = await api("GET", "adapters/SONOS/binding-schema")
    assert set(schema["properties"]["metric"]["enum"]) == set(expected) | {
        "audio_request",
        "audio_cancel",
        "audio_ready",
        "audio_status",
    }
    instance = await api("POST", "adapters/instances", {"name": "Studio", "adapter_type": "SONOS", "config": CONFIG, "enabled": False}, 201)
    instance_id = instance["id"]
    route = f"adapters/instances/{instance_id}"
    points = {}
    events = []

    async def record(event):
        if event.source_adapter == "SONOS":
            events.append(event)

    bus = get_event_bus()
    bus.subscribe(DataValueEvent, record)
    try:
        for metric, (kind, _) in expected.items():
            dp = await api("POST", "datapoints/", {"name": f"Player-{metric}-{uuid.uuid4().hex[:6]}", "data_type": kind}, 201)
            assert_datapoint_shape(dp)
            path = points[metric] = f"datapoints/{dp['id']}"
            payload = {"adapter_instance_id": instance_id, "direction": "SOURCE", "config": {"metric": metric}}
            bound = await api("POST", f"{path}/bindings", payload, 201)
            if metric == "volume":
                volume = f"{path}/bindings/{bound['id']}"
                await api("POST", f"{path}/bindings", payload | {"direction": "DEST"}, 422)
                await api("PATCH", volume, {"direction": "BOTH"}, 422)

        await api("PATCH", route, {"enabled": True})
        first = get_instance_by_id(instance_id)
        poller = first._task
        await until(lambda: len(events) == 6)
        for metric, (_, value) in expected.items():
            result = await api("GET", points[metric] + "/value")
            assert_value_out_shape(result)
            assert (result["value"], result["quality"]) == (value, "good")
        assert not player.sockets

        player.volume = 42
        await api("PATCH", volume, {"enabled": True})
        await until(lambda: len(events) == 7)
        assert events[-1].value == 42 and first._task is poller
        player.capabilities = []
        await api("POST", route + "/restart")
        assert poller.done()
        await until(lambda: len(events) == 13)
        assert (await api("GET", points["audio_clip"] + "/value"))["value"] == "unsupported"
        second = get_instance_by_id(instance_id)
        assert second is not first

        player.uid = OTHER
        await api("PATCH", volume, {"enabled": True})
        await until(lambda: len(events) == 19)
        assert (await api("GET", route))["status_detail_code"] == "sonosPlayerMismatch"
        assert (await api("GET", points["volume"] + "/value"))["quality"] == "bad"
        assert (await api("GET", points["available"] + "/value"))["value"] is False
        assert (await api("GET", points["audio_clip"] + "/value"))["value"] == "unknown"

        poller = second._task
        await api("PATCH", route, {"enabled": False})
        assert poller.done() and get_instance_by_id(instance_id) is None
        assert not player.sockets and len(events) == 19
    finally:
        bus.unsubscribe(DataValueEvent, record)
        await api("DELETE", route, status=204)
        for path in points.values():
            await api("DELETE", path, status=204)


async def test_catalogue_sheet(api, player, monkeypatch):
    """A pre-scoped STRING write reaches a real play through a saved OBS graph."""
    import json
    from datetime import UTC, datetime, timedelta

    import httpx

    from obs import audio, config
    from obs.core.write_router import get_write_router
    from obs.db.database import get_db
    from obs.main import create_app
    from tests.integration.test_logic_read_object_initial_value import _read_write_flow
    from tests.unit.test_audio_http import listener

    if not hasattr(exception, "SonosCommandOutcomeUnknown"):
        pytest.skip("Requires the pinned client")
    device = AudioPlayer(player)
    device.after_load = (snapshot(("owned", "ACTIVE"), ("owned", "DONE")),)
    settings = config.get_settings()
    db = get_db()
    media = (b"\xff\xfb\x94\xc0" + bytes(380)) * 60
    async with db.transaction():
        mid = (await audio.add(db, "Fixture " + uuid.uuid4().hex, media))["media_id"]
    points = {}
    payload = {"name": "Speaker", "adapter_type": "SONOS", "config": CONFIG | {"playback": "native"}, "enabled": True}
    inst = await api("POST", "adapters/instances", payload, 201)
    route = "adapters/instances/" + inst["id"]
    graph = None
    fetched = []

    async def download(options):
        async with httpx.AsyncClient(trust_env=False) as http:
            response = await http.get(options["streamUrl"])
            fetched.append((response.status_code, response.content, options["volume"]))

    device.recording = download
    try:
        async with listener(create_app()) as base:
            monkeypatch.setattr(settings, "audio", config.AudioSettings(base_url=base, allowed_networks=["127.0.0.0/8"]))
            await api("POST", "adapters/instances", payload, 422)
            for metric in ("trigger", "audio_request", "audio_cancel", "audio_ready", "audio_status"):
                point = await api("POST", "datapoints/", {"name": metric + uuid.uuid4().hex[:6], "data_type": "STRING"}, 201)
                points[metric] = point["id"]
                if metric == "trigger":
                    continue
                target = "datapoints/" + point["id"] + "/bindings"
                binding = {
                    "adapter_instance_id": inst["id"],
                    "direction": "DEST" if metric in ("audio_request", "audio_cancel") else "SOURCE",
                    "config": {"metric": metric},
                }
                await api("POST", target, binding | {"send_on_change": True}, 422)
                created = await api("POST", target, binding, 201)
                await api("PATCH", target + "/" + created["id"], {"send_throttle_ms": 200}, 422)
                if metric == "audio_request":
                    command = created["id"]
            adapter = get_instance_by_id(inst["id"])
            await until(lambda: adapter.reason() == "ready")
            await api("POST", route + "/test", {"config": payload["config"]})
            await api("POST", "adapters/SONOS/test", {"config": payload["config"]})
            assert not player.clips
            flow = _read_write_flow(points["trigger"], points["audio_request"])
            flow["edges"].append({**flow["edges"][0], "id": "pulse", "sourceHandle": "changed", "targetHandle": "trigger"})
            assert not (await api("POST", "logic/graphs/validate", flow))["warnings"]
            sheet = {"name": "Chime", "flow_data": flow, "enabled": True}
            graph = (await api("POST", "logic/graphs", sheet, 201))["id"]
            path = f"logic/graphs/{graph}"
            assert (await api("GET", path + "/run-preflight"))["allowed"]
            ready = json.loads((await api("GET", "datapoints/" + points["audio_ready"] + "/value"))["value"])

            def press(order):
                return json.dumps(
                    {
                        "v": 1,
                        "session": ready["session"],
                        "episode": "A",
                        "order": order,
                        "start_by": (datetime.now(UTC) + timedelta(seconds=2)).isoformat().replace("+00:00", "Z"),
                        "volume": 20,
                        "media_id": mid,
                        "priority": 1,
                    }
                )

            first = press(1)
            dp = uuid.UUID(points["audio_request"])
            router = get_write_router()
            await router.handle(dp, first)
            await router.write_binding(dp, uuid.UUID(command), first)
            await get_event_bus().publish(DataValueEvent(dp, first, "good", "logic", initialization=True))
            await get_event_bus().publish(DataValueEvent(dp, first, "bad", "api"))
            assert adapter.audio.active is None and not player.clips

            async def trigger(value):
                await api("POST", "datapoints/" + points["trigger"] + "/value", {"value": value}, 204)

            await trigger(first)
            await until(lambda: adapter.last_result and adapter.last_result["phase"] == "done")
            await trigger(first)
            await api("PUT", path, sheet)
            await trigger(press(2))
            await until(lambda: adapter.last_result.get("order") == 2 and adapter.last_result["phase"] == "done")
            assert fetched == [(200, media, 20)] * 2
            assert player.calls.count("loadAudioClip") == 2
            await api("POST", route + "/restart")
            await trigger(first)
            assert player.calls.count("loadAudioClip") == 2
    finally:
        if graph:
            await api("DELETE", "logic/graphs/" + graph, status=204)
        await api("DELETE", route, status=204)
        for point_id in points.values():
            await api("DELETE", "datapoints/" + point_id, status=204)
        await db.execute_and_commit("DELETE FROM audio_clips WHERE media_id=?", (mid,))
        audio.clear_links()


def _receipt_targets(graph):
    from obs.logic.manager import get_logic_manager

    states = get_logic_manager()._countdowns.get(graph, {})
    return {key: state.target for key, state in states.items() if state.active}


@pytest.mark.parametrize("missing", [1, 2])
async def test_two_receipt_waits(api, missing):
    """A later matching acceptance counts even when the initial receipt was lost."""
    import json
    import logging
    from time import monotonic

    points = []
    graph = None
    alarms = []

    async def capture(event):
        if str(event.datapoint_id) == points[-1]:
            alarms.append((event.value, monotonic()))

    bus = get_event_bus()
    try:
        for _ in range(3):
            dp = await api("POST", "datapoints/", {"name": "Watch " + uuid.uuid4().hex, "data_type": "STRING"}, 201)
            points.append(dp["id"])
        bus.subscribe(DataValueEvent, capture)
        flow = _receipt_graph(*points)
        assert not (await api("POST", "logic/graphs/validate", flow))["warnings"]
        graph = (await api("POST", "logic/graphs", {"name": "Watch replies", "flow_data": flow, "enabled": True}, 201))["id"]
        assert (await api("GET", f"logic/graphs/{graph}/run-preflight"))["allowed"]

        async def event(index, order, op="play", episode="A"):
            payload = {"session": "S", "episode": episode, "order": order, "op": op}
            if index == 1:
                payload["phase"] = "accepted"
            value = json.dumps(payload)
            await api("POST", "datapoints/" + points[index] + "/value", {"value": value}, 204)

        starts, deadlines = {}, {}
        for order in (1, 2):
            starts[order] = monotonic()
            await event(0, order)
            deadlines[order] = _receipt_targets(graph)[f"wait{order}"]
            assert starts[order] + 1 <= deadlines[order] <= monotonic() + 1
        assert deadlines[1] < deadlines[2]
        await event(1, missing, "cancel")
        await event(1, missing, episode="B")
        await event(1, 2 if missing == 1 else 1)
        deadline = deadlines[missing]
        assert _receipt_targets(graph) == {f"wait{missing}": deadline}

        # The receipt budget is one second. Allow the scheduler to publish later.
        await until(lambda: alarms)
        label, warned = alarms[0]
        assert json.loads(label) == {"player": PLAYER, "episode": "A", "order": missing, "op": "play", "session": "S"} and warned >= deadline
        logging.getLogger(__name__).info(
            "Receipt warning %.1f ms from submission, %.1f ms past deadline", (warned - starts[missing]) * 1000, (warned - deadline) * 1000
        )
        await event(1, 1)
        await event(1, 2)
        assert not _receipt_targets(graph) and len(alarms) == 1
    finally:
        bus.unsubscribe(DataValueEvent, capture)
        if graph:
            await api("DELETE", "logic/graphs/" + graph, status=204)
        for dp in points:
            await api("DELETE", "datapoints/" + dp, status=204)


async def test_retired_commands_and_partial_import(api, player):
    payload = {"name": "Import", "adapter_type": "SONOS", "config": CONFIG | {"playback": "native"}, "enabled": True}
    legacy = CONFIG | {"clip_enabled": True, "clip_url": "https://example.invalid/old.mp3", "clip_volume": 20}
    await api("POST", "adapters/instances", payload | {"config": legacy}, 422)
    reader = (await api("POST", "adapters/instances", payload | {"config": CONFIG, "name": "Reader"}, 201))["id"]
    owner = (await api("POST", "adapters/instances", payload, 201))["id"]
    route = "adapters/instances/" + owner
    point = await api("POST", "datapoints/", {"name": uuid.uuid4().hex, "data_type": "STRING"}, 201)
    path = "datapoints/" + point["id"]
    try:
        await api("PATCH", route, {"config": legacy}, 422)
        await api("POST", route + "/sonos/recover", {"confirmation": "stale", "verified_high_water": 1}, 422)
        dest = {"adapter_instance_id": owner, "direction": "DEST"}
        for metric in ("clip_play", "clip_cancel", "clip_status"):
            await api("POST", path + "/bindings", dest | {"config": {"metric": metric}}, 422)
        binding = await api("POST", path + "/bindings", dest | {"config": {"metric": "audio_request"}}, 201)
        await api("POST", path + "/value", {"value": "42"}, 204)
        assert get_instance_by_id(owner).last_result["reason"] == "invalid"
        from obs.db.database import get_db

        retired = str(uuid.uuid4())
        await get_db().execute_and_commit(
            """INSERT INTO adapter_bindings(id,datapoint_id,adapter_type,adapter_instance_id,direction,config,enabled,created_at,updated_at)
               VALUES(?,?,'SONOS',?,'SOURCE','{"metric":"clip_status"}',0,'t','t')""",
            (retired, point["id"], owner),
        )
        links = await api("GET", route + "/bindings")
        assert any(b["binding_id"] == retired and not b["enabled"] and b["datapoint_id"] == point["id"] for b in links)
        await api("PATCH", path + "/bindings/" + retired, {"enabled": True}, 422)
        exported = await api("GET", "config/export")
        assert all(b["id"] != retired for b in exported["bindings"])
        body = {k: exported[k] for k in ("obs_version", "exported_at")} | {
            "datapoints": [],
            "logic_graphs": [],
            "bindings": [b for b in exported["bindings"] if b["id"] == binding["id"]],
            "adapter_instances": [a for a in exported["adapter_instances"] if a["id"] == owner],
            "app_settings": [{"key": "sonos.last_request." + owner, "value": "1"}],
        }
        orphan = body["bindings"][0] | {"id": str(uuid.uuid4()), "adapter_instance_id": str(uuid.uuid4())}
        rejected = await api("POST", "config/import", body | {"bindings": [orphan], "adapter_instances": []})
        assert rejected["bindings_created"] == 0 and any(orphan["id"] in error for error in rejected["errors"])
        assert not (await api("POST", "config/import", body))["errors"]
        assert (await api("GET", route))["enabled"]
        body["bindings"][0]["send_on_change"] = True
        assert (await api("POST", "config/import", body))["errors"]
        assert not (await api("GET", route))["enabled"]
        body["adapter_instances"][0]["config"] = legacy
        body["bindings"][0]["config"] = {"metric": "clip_play"}
        assert (await api("POST", "config/import", body))["errors"]
        assert get_instance_by_id(owner) is None and not player.clips
    finally:
        await api("DELETE", route, status=204)
        await api("DELETE", path, status=204)
        await api("DELETE", "adapters/instances/" + reader, status=204)


@pytest.mark.parametrize("include_config", [True, False])
async def test_disabled_without_playback_client(api, player, monkeypatch, include_config):
    from obs.adapters.sonos import adapter

    payload = {"name": "Missing client", "adapter_type": "SONOS", "config": CONFIG | {"playback": "native"}, "enabled": True}
    inst = await api("POST", "adapters/instances", payload, 201)
    route = "adapters/instances/" + inst["id"]
    try:
        with monkeypatch.context() as patch:
            patch.setattr(adapter, "exception", None)
            body = {"enabled": False}
            if include_config:
                body["config"] = inst["config"]
            result = await api("PATCH", route, body)
            assert not result["enabled"] and result["config"] == inst["config"]
            assert get_instance_by_id(inst["id"]) is None
            await api("PATCH", route, {"enabled": True}, 422)
            await api("POST", "adapters/instances", payload, 422)
            await api("PATCH", route, {"enabled": False, "config": inst["config"] | {"volume_limit": 0}}, 422)
            assert not (await api("GET", route))["enabled"]
        assert (await api("PATCH", route, {"enabled": True}))["enabled"]
        assert not player.clips
    finally:
        await api("DELETE", route, status=204)


async def test_command_ownership_and_binding_migration(api, player):
    instances = []
    points = []

    async def create(name, kind="SONOS"):
        config = CONFIG if kind == "SONOS" else {"host": "127.0.0.1"}
        row = await api("POST", "adapters/instances", {"adapter_type": kind, "name": name, "config": config, "enabled": False}, 201)
        instances.append(row["id"])
        return row["id"]

    async def point():
        row = await api("POST", "datapoints/", {"name": uuid.uuid4().hex, "data_type": "STRING"}, 201)
        points.append(row["id"])
        return f"datapoints/{row['id']}/bindings"

    try:
        source = await create("Source")
        target = await create("Target")
        broker = await create("Broker", "MQTT")
        route = f"adapters/instances/{source}"
        await api("POST", route + "/sonos/recover", {"confirmation": "stale"}, 404)
        command = {"adapter_instance_id": source, "direction": "DEST", "config": {"metric": "audio_request"}}
        mqtt = {"adapter_instance_id": broker, "direction": "DEST", "config": {"topic": "test/sonos"}}
        reading = {"adapter_instance_id": source, "direction": "SOURCE", "config": {"metric": "transport"}}
        read_path = await point()
        command_path = await point()
        other_path = await point()
        read = await api("POST", read_path, reading, 201)
        await api("POST", read_path, mqtt, 201)
        await api("POST", read_path, command, 422)
        bound = await api("POST", command_path, command, 201)
        await api("POST", command_path, mqtt, 422)
        await api("POST", other_path, command, 422)

        # A partial reload must not arm the player while a persisted binding is missing.
        await api("PATCH", route, {"enabled": True, "config": CONFIG | {"playback": "native"}})
        adapter = get_instance_by_id(source)
        assert adapter.admitting
        request = next(b for b in adapter.get_bindings() if str(b.id) == bound["id"])
        await adapter.reload_bindings([request])
        with pytest.raises(PermissionError, match="Sonos command disabled"):
            await adapter.write(request, "{}")
        assert not player.clips
        await api("PATCH", route, {"enabled": False})

        # No partial migration of readings while a command still belongs to the player.
        move = {"target_instance_id": target}
        await api("POST", route + "/bindings/migrate", move, 422)
        assert {b["binding_id"] for b in await api("GET", route + "/bindings")} == {read["id"], bound["id"]}
        await api("DELETE", command_path + "/" + bound["id"], status=204)
        result = await api("POST", route + "/bindings/migrate", move)
        assert result["migrated"] == 1 and result["skipped"] == 0
        assert (await api("GET", f"adapters/instances/{target}/bindings"))[0]["binding_id"] == read["id"]
    finally:
        for dp in points:
            await api("DELETE", "datapoints/" + dp, status=204)
        for owner in instances:
            await api("DELETE", "adapters/instances/" + owner, status=204)
