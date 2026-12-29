"""Local Sonos through normal instance, binding and value routes with a disposable broker."""

import asyncio
import uuid

import pytest
from sonos_websocket import exception

from obs.adapters.registry import get_instance_by_id
from obs.core.event_bus import DataValueEvent, get_event_bus
from tests.integration.conftest import assert_datapoint_shape, assert_value_out_shape
from tests.sonos_player import CLIP_CONFIG, CONFIG, OTHER, PLAYER, AudioPlayer, snapshot, synthetic_player, until  # noqa: F401

pytestmark = pytest.mark.integration


@pytest.fixture
def api(client, auth_headers):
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
    assert set(schema["properties"]["metric"]["enum"]) == set(expected) | {"clip_play", "clip_cancel", "clip_status"}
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


async def test_clip_commands_through_datapoints(api, player):
    payload = {"name": "Studio clips", "adapter_type": "SONOS", "config": CLIP_CONFIG, "enabled": False}
    if not hasattr(exception, "SonosCommandOutcomeUnknown"):
        await api("POST", "adapters/instances", payload, 422)
        assert not player.calls
        return
    device = AudioPlayer(player)
    device.before_load, device.after_load = device.after_load, ()
    device.before_cancel, device.after_cancel = device.after_cancel, ()
    instance = await api("POST", "adapters/instances", payload, 201)
    route = f"adapters/instances/{instance['id']}"
    points = {}
    try:
        for metric in ("clip_play", "clip_cancel", "clip_status", "audio_clip"):
            source = metric in ("clip_status", "audio_clip")
            dp = await api("POST", "datapoints/", {"name": f"Sonos-{metric}", "data_type": "STRING" if source else "INTEGER"}, 201)
            path = points[metric] = f"datapoints/{dp['id']}"
            binding = {"adapter_instance_id": instance["id"], "direction": "SOURCE" if source else "DEST", "config": {"metric": metric}}
            await api("POST", path + "/bindings", binding | {"direction": "BOTH"}, 422)
            await api("POST", path + "/bindings", binding, 201)

        player.household = None
        player.control_id = "Sonos_test"
        await api("PATCH", route, {"enabled": True})
        adapter = get_instance_by_id(instance["id"])

        async def write(metric, value):
            await api("POST", points[metric] + "/value", {"value": value}, 204)

        async def expect(status):
            async with asyncio.timeout(3):
                while (await api("GET", points["clip_status"] + "/value"))["value"] != status:
                    await asyncio.sleep(0.01)

        await write("clip_play", 42)
        await expect("42:active")
        await write("clip_cancel", 41)
        await write("clip_cancel", 42)
        await expect("42:dismissed")
        assert player.status_reads == player.calls.count("probe") == 1
        assert player.clips[-1][1] == {"id": "owned"}

        device.load = [{"success": True}, {"id": ""}]
        await write("clip_play", 43)
        await expect("43:load_unknown")
        await write("clip_cancel", 43)
        await write("clip_cancel", 44)
        await api("POST", route + "/restart")
        adapter = get_instance_by_id(instance["id"])
        await write("clip_play", 43)
        await write("clip_play", 44)
        assert adapter._playback is None
        device.load = [{"success": True}, {"id": "next"}]
        device.after_load = (snapshot(("next", "ACTIVE"), ("next", "DONE")),)
        await write("clip_play", 45)
        await expect("45:done")
        device.load = [{"success": True, "response": "cancelAudioClip"}, {"id": "foreign"}]
        await write("clip_play", 46)
        await expect("46:load_unknown")
        await write("clip_cancel", 46)
        assert player.calls.count("loadAudioClip") == 4 and player.calls.count("cancelAudioClip") == 1
        await api("PATCH", route, {"enabled": False})
        assert not player.sockets
    finally:
        await api("DELETE", route, status=204)
        for path in points.values():
            await api("DELETE", path, status=204)
