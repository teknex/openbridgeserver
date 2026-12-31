"""Read-only player contract exercised through both released clients."""

import asyncio
import uuid

import pytest
from pydantic import ValidationError

from obs.adapters.sonos import adapter
from obs.adapters.sonos.adapter import SonosAdapter, SonosBindingConfig, SonosConfig
from obs.core.event_bus import DataValueEvent, EventBus
from obs.models.binding import AdapterBinding
from tests.sonos_player import CONFIG, OTHER, PLAYER, synthetic_player, until  # noqa: F401


async def capability(config):
    async with SonosAdapter(EventBus(), config.model_dump())._client() as (_, result):
        return result


def binding(metric, **kwargs):
    return AdapterBinding(datapoint_id=uuid.uuid4(), adapter_type="SONOS", direction="SOURCE", config={"metric": metric}, **kwargs)


@pytest.mark.parametrize("change", [{"host": "example.org"}, {"player_id": "Studio"}, {"poll_interval": 0}, {"token": "unused"}])
def test_reject_invalid_config(change):
    with pytest.raises(ValidationError):
        SonosConfig(**(CONFIG | change))


def test_source_only():
    with pytest.raises(ValidationError):
        SonosBindingConfig(metric="play")
    config = SonosBindingConfig(metric="volume")
    SonosAdapter.validate_binding_data_type(config, "INTEGER")
    with pytest.raises(ValueError, match="INTEGER"):
        SonosAdapter.validate_binding_data_type(config, "STRING")
    SonosAdapter.validate_binding_direction(config, "SOURCE")
    with pytest.raises(ValueError, match="SOURCE"):
        SonosAdapter.validate_binding_direction(config, "BOTH")


@pytest.mark.parametrize(
    "capabilities, expected",
    [
        (["AUDIO_CLIP"], "supported"),
        ([], "unsupported"),
        (["AIRPLAY"], "unsupported"),
        (None, "unknown"),
        ("AUDIO_CLIP", "unknown"),
        ([None], "unknown"),
    ],
)
async def test_capability_requires_explicit_list(player, capabilities, expected):
    player.capabilities = capabilities
    assert await capability(SonosConfig(**CONFIG)) == expected
    assert player.calls == ["probe", "getGroups"]
    assert not player.sockets


async def test_capability_checks_id_and_success(player):
    config = SonosConfig(**CONFIG, household_id="Sonos_test")
    player.household = None
    player.websocket_id = OTHER
    assert await capability(config) == "unknown"
    player.websocket_id = PLAYER
    player.success = False
    assert await capability(config) == "unknown"
    player.success = True
    assert await capability(config) == "supported"
    assert player.calls == ["getGroups"] * 3


async def test_player_identity_and_recovery(player):
    bus = EventBus()
    instance = SonosAdapter(bus, CONFIG)
    events = []

    async def record(event):
        events.append(event)

    bus.subscribe(DataValueEvent, record)
    metrics = ["available", "transport", "volume", "mute", "group_members", "audio_clip"]
    bindings = [binding(m) for m in metrics]
    await instance.reload_bindings(bindings)
    await instance.connect()
    try:
        await until(lambda: len(events) == 6)
        assert [e.value for e in events] == [True, "PLAYING", 24, False, f"{PLAYER},{OTHER}", "supported"]
        for event, bound in zip(events, bindings, strict=True):
            assert event.binding_id == bound.id and event.datapoint_id == bound.datapoint_id
            assert event.quality == "good" and event.source_adapter == "SONOS"
            assert event.origin.address == f"{PLAYER}#{bound.config['metric']}"
            assert await instance.read(bound) == event.value
        player.name = "Office"
        player.volume = 38
        player.peer = False
        player.household = None
        await instance.reload_bindings(bindings)
        await until(lambda: len(events) == 9)
        assert [(e.value, e.quality) for e in events[6:]] == [(38, "good"), (PLAYER, "good"), ("unknown", "uncertain")]
        assert instance.connected
        assert instance.reason() == "disabled"
        player.uid = OTHER
        player.volume = 99
        player.calls.clear()
        await instance.reload_bindings(bindings)
        await until(lambda: len(events) == 14)
        assert instance.last_detail_code == "sonosPlayerMismatch" and not instance.connected
        assert player.calls == ["GetZoneGroupState"]
        assert events[9].value is False
        for event in events[10:]:
            assert event.value is None and event.quality == "bad"
            assert event.suppress_write_propagation and event.suppress_action_triggers
        assert await instance.read(bindings[2]) is None
        player.uid = PLAYER
        player.volume = 12
        player.household = "Sonos_test"
        player.mute = 1
        player.capabilities = []
        await instance.reload_bindings(bindings)
        await until(lambda: len(events) == 20)
        assert instance.connected and instance.last_detail_code is None
        assert [e.value for e in events[-6:]] == [True, "PLAYING", 12, True, PLAYER, "unsupported"]
    finally:
        await instance.disconnect()


@pytest.mark.parametrize("action", ["GetTransportInfo", "GetMute"])
async def test_replacement_during_poll_discards_entire_sample(player, action):
    player.replace_on = action
    bus = EventBus()
    instance = SonosAdapter(bus, CONFIG)
    events = []

    async def record(event):
        events.append((event.value, event.quality))

    bus.subscribe(DataValueEvent, record)
    metrics = ["volume", "mute", "transport", "group_members", "available", "audio_clip"]
    await instance.reload_bindings([binding(metric) for metric in metrics])
    await instance.connect()
    try:
        await until(lambda: len(events) == len(metrics))
        assert events == [(None, "bad")] * 4 + [(False, "good"), ("unknown", "uncertain")]
        assert instance.last_detail_code == "sonosPlayerMismatch" and not instance.connected
        assert "probe" not in player.calls
    finally:
        await instance.disconnect()


async def test_group_change_during_read_discards_sample_even_with_stable_player_id(player):
    player.ungroup_on = "GetMute"
    instance = SonosAdapter(EventBus(), CONFIG)
    await instance._poll()
    assert instance.last_detail_code == "sonosPlayerMismatch"
    assert await instance.read(binding("volume")) is None
    await instance._poll()
    assert instance.connected and await instance.read(binding("group_members")) == PLAYER


async def test_read_budget_exhaustion_stops_further_soap_calls(player, monkeypatch):
    instance = SonosAdapter(EventBus(), CONFIG)
    # Spend the read budget on the initial topology check.
    with monkeypatch.context() as patch:
        patch.setattr(adapter, "monotonic", lambda: adapter._TIMEOUT if player.calls else 0)
        await instance._poll()
    assert instance.last_detail_code == "sonosReadFailed"
    assert player.calls == ["GetZoneGroupState"]
    await instance._poll()
    assert instance.connected and await instance.read(binding("volume")) == player.volume


async def test_timeout_isolation_and_automatic_retry(player, monkeypatch):
    monkeypatch.setattr(adapter, "_TIMEOUT", 0.25)
    instance = SonosAdapter(EventBus(), CONFIG)
    instance._cfg.poll_interval = 0.1
    samples = []
    volume = binding("volume")

    async def capture(event):
        if event.binding_id == volume.id:
            samples.append((event.value, event.quality))

    instance._bus.subscribe(DataValueEvent, capture)
    await instance.reload_bindings([volume])
    await instance.connect()
    try:
        await until(lambda: samples == [(24, "good")])
        player.block = asyncio.Event()
        await until(player.waiting.is_set)
        # A second OBS event still runs while the real SoCo call is blocked.
        tick = asyncio.Event()

        async def observe(event):
            tick.set()

        instance._bus.subscribe(DataValueEvent, observe)
        await instance._bus.publish(DataValueEvent(uuid.uuid4(), 1, "good", "OTHER"))
        assert tick.is_set() and instance.last_detail_code is None
        await until(lambda: instance.last_detail_code == "sonosReadFailed")
        assert await instance.read(binding("available")) is False
        await until(lambda: samples[-1] == (None, "bad"))
        player.volume = 32
        player.block.set()
        await until(lambda: samples[-1] == (32, "good"))
        assert instance.connected and await instance.read(volume) == 32
        assert samples == [(24, "good"), (None, "bad"), (32, "good")]
    finally:
        await instance.disconnect()


async def test_reload_during_read_and_stop_drain(player, mock_bus):
    instance = SonosAdapter(mock_bus, CONFIG)
    old = binding("volume")
    new = binding("volume", value_formula="x * 2", value_map={"48": "high"})
    player.block = asyncio.Event()
    await instance.reload_bindings([old])
    await instance.connect()
    task = instance._task
    try:
        await instance.connect()
        assert instance._task is task
        await until(player.waiting.is_set)
        await instance.reload_bindings([new, binding([]), binding("mute", enabled=False), old.model_copy(update={"direction": "DEST"})])
        assert instance.get_bindings() == [new]
        player.block.set()
        await until(lambda: mock_bus.publish.await_count == 2)
        event = mock_bus.publish.await_args.args[0]
        assert event.value == "high" and event.binding_id == new.id
        assert await instance.read(new) == 24
        with pytest.raises(PermissionError):
            await instance.write_with_context(new, 77, logical_value=77)
        player.waiting.clear()
        player.block.clear()
        await instance.reload_bindings([])
        await until(player.waiting.is_set)
        stop = asyncio.create_task(instance.disconnect())
        await asyncio.sleep(0.02)
        assert not stop.done()
        player.block.set()
        await stop
        assert task.done() and not instance.connected and await instance.read(new) is None
        assert mock_bus.publish.await_count == 3
    finally:
        player.block.set()
        await instance.disconnect()


@pytest.mark.parametrize("change", [{"volume": 101}, {"transport": ""}, {"mute": 2}])
async def test_invalid_state_fails_closed(player, change):
    vars(player).update(change)
    instance = SonosAdapter(EventBus(), CONFIG)
    await instance._poll()
    assert instance.last_detail_code == "sonosReadFailed"


async def test_stop_during_capability_read_closes_socket(player):
    player.silent = True
    instance = SonosAdapter(EventBus(), CONFIG)
    await instance.reload_bindings([binding("audio_clip")])
    await instance.connect()
    task = instance._task
    try:
        await until(lambda: "probe" in player.calls)
        assert player.sockets
    finally:
        await asyncio.wait_for(instance.disconnect(), timeout=1)
    assert task.done() and not player.sockets
