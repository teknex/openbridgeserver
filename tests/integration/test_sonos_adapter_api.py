"""Local Sonos through normal instance, binding and value routes with a disposable broker."""

import uuid

import pytest

from obs.adapters.registry import get_instance_by_id
from obs.core.event_bus import DataValueEvent, get_event_bus
from tests.integration.conftest import assert_datapoint_shape, assert_value_out_shape
from tests.sonos_player import CONFIG, OTHER, PLAYER, synthetic_player, until  # noqa: F401

pytestmark = pytest.mark.integration


async def test_local_player_bindings(client, auth_headers, player):
    expected = {
        "available": ("BOOLEAN", True),
        "transport": ("STRING", "PLAYING"),
        "volume": ("INTEGER", 24),
        "mute": ("BOOLEAN", False),
        "group_members": ("STRING", f"{PLAYER},{OTHER}"),
        "audio_clip": ("STRING", "supported"),
    }

    async def api(method, path, body=None, status=200):
        result = await client.request(method, f"/api/v1/{path}", headers=auth_headers, json=body)
        assert result.status_code == status, result.text
        return result.json() if result.content else None

    schema = await api("GET", "adapters/SONOS/schema")
    assert set(schema["required"]) == {"host", "player_id"}
    schema = await api("GET", "adapters/SONOS/binding-schema")
    assert set(schema["properties"]["metric"]["enum"]) == set(expected)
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
