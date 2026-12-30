"""Correlate independent play and control receipts on a saved Logic sheet."""

import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta
from time import monotonic

import pytest

from obs.adapters.sonos.contract import Cancel, Close, Play
from obs.core.event_bus import DataValueEvent, get_event_bus
from tests.integration.test_sonos_adapter_api import _api, _receipt_targets
from tests.sonos_player import OTHER, PLAYER, until
from tests.sonos_sheet import Press, receipt_graph

pytestmark = pytest.mark.integration
# The sheet fixture and its teardown use the session app and its asyncio locks.
app_loop = pytest.mark.asyncio(loop_scope="session")
S, T = "a" * 32, "b" * 32
MEDIA = "clip_" + "1" * 32
AT = datetime(2026, 12, 31, 23, 59, 59, 750000, UTC)


def key(session, episode, order=1, op="play"):
    return {"player": PLAYER, "session": session, "episode": episode, "order": order, "op": op}


def press(serial, episode, first, session=S):
    return Press(serial=serial, first=first, episode=episode, session=session, at=AT, volume=24, priority=1, media_id=MEDIA).trigger()


@pytest.fixture
async def sheet(client, auth_headers, request):
    api = _api(client, auth_headers)
    points = {}
    graph = None
    events = {"alarm": [], "audio_request": [], "audio_cancel": []}

    async def capture(event):
        for name, log in events.items():
            if str(event.datapoint_id) == points[name]:
                log.append(json.loads(event.value))

    async def send(name, value):
        await api("POST", f"datapoints/{points[name]}/value", {"value": json.dumps(value)}, 204)

    async def save(*, replace_memory=False):
        if replace_memory:
            from obs.logic.manager import get_logic_manager

            await until(lambda: get_logic_manager()._hysteresis[graph].get("busy1", {}).get("value"))
            # Deliberately break continuity while keeping the original Countdown.
            for n in flow["nodes"]:
                if n["id"] == "key1":
                    n["id"] = "replacement"
            for link in flow["edges"]:
                for end in ("source", "target"):
                    if link[end] == "key1":
                        link[end] = "replacement"
        await api("PUT", f"logic/graphs/{graph}", definition | {"name": "Renamed"})

    bus = get_event_bus()
    try:
        for name in ("trigger", "reply", "audio_ready", *events):
            dp = await api("POST", "datapoints/", {"name": uuid.uuid4().hex, "data_type": "STRING"}, 201)
            points[name] = dp["id"]
        bus.subscribe(DataValueEvent, capture)
        outputs = points if getattr(request, "param", True) else None
        flow = receipt_graph(points["trigger"], points["reply"], points["alarm"], outputs=outputs)
        assert not (await api("POST", "logic/graphs/validate", flow))["warnings"]
        definition = {"name": "Receipt example", "flow_data": flow, "enabled": True}
        graph = (await api("POST", "logic/graphs", definition, 201))["id"]
        assert (await api("GET", f"logic/graphs/{graph}/run-preflight"))["allowed"]
        await send("audio_ready", {"session": S, "ready": True})
        yield send, events, save, lambda: _receipt_targets(graph)
    finally:
        bus.unsubscribe(DataValueEvent, capture)
        if graph:
            await api("DELETE", f"logic/graphs/{graph}", status=204)
        for dp in points.values():
            await api("DELETE", f"datapoints/{dp}", status=204)


@pytest.mark.parametrize("session", [S, T], ids=["same", "new"])
@pytest.mark.parametrize("replies", ["B", "A", "AB", "BA", ""])
@app_loop
async def test_overlapping_starts(sheet, session, replies):
    send, events, save, targets = sheet
    keys = {"A": key(S, "A"), "B": key(session, "B")}
    start = monotonic()
    await send("trigger", press(1, "A", 1))
    if session != S:
        await send("audio_ready", {"session": session, "ready": True})
    await asyncio.sleep(max(0, start + 0.120 - monotonic()))
    await send("trigger", press(2, "B", 2, session))
    commands = [Play.model_validate(doc) for doc in events["audio_request"]]
    assert [(p.session, p.episode, p.order) for p in commands] == [(S, "A", 1), (session, "B", 1)]
    deadlines = targets()
    assert deadlines["wait1"] < deadlines["wait2"]
    await save()
    assert targets() == deadlines
    for wrong in ({"player": OTHER}, {"op": "cancel"}, {"session": "c" * 32}, {"episode": "C"}, {"order": 2}, {"order": True}, {"phase": "bogus"}):
        await send("reply", keys["A"] | {"phase": "received"} | wrong)
    assert targets() == deadlines
    for name in replies:
        for phase in ("received", "done"):
            await send("reply", keys[name] | {"phase": phase})
    missing = [k for name, k in keys.items() if name not in replies]
    assert len(targets()) == len(missing)
    await until(lambda: not targets() and len(events["alarm"]) >= len(missing))
    for k in keys.values():
        await send("reply", k | {"phase": "accepted"})
    assert sorted(events["alarm"], key=lambda item: item["episode"]) == missing
    assert len(events["audio_request"]) == 2 and not events["audio_cancel"]


@pytest.mark.parametrize("sheet", [False], indirect=True)
@pytest.mark.parametrize("session", [S, T], ids=["same", "new"])
@app_loop
async def test_scoped_b2_does_not_replace_a1(sheet, session):
    send, events, save, targets = sheet
    for episode, order, scope in (("A", 1, S), ("B", 2, session)):
        request = Play(v=1, episode=episode, order=order, session=scope, start_by="2027-01-01T00:00:01Z", volume=20, media_id=MEDIA, priority=1)
        await send("trigger", request.model_dump())
        if order == 1:
            await asyncio.sleep(0.12)
    await save()
    assert len(targets()) == 2
    await send("reply", key(S, "A") | {"phase": "accepted"})
    assert list(targets()) == ["wait2"]
    await send("reply", key(session, "B", 2) | {"phase": "received"})
    assert not targets() and not events["alarm"]


@app_loop
async def test_repeated_press_capacity_and_reuse(sheet):
    send, events, save, targets = sheet
    first, repeat = press(1, "A", 1), press(2, "A", 1)
    await send("trigger", first)
    original = targets()
    await send("trigger", first)
    await save()
    await send("trigger", first)
    assert targets() == original
    await send("trigger", repeat)
    assert len(targets()) == 2
    requests = [Play.model_validate(doc) for doc in events["audio_request"]]
    assert [p.order for p in requests] == [1, 2]
    assert requests[0].deadline == requests[1].deadline == AT + timedelta(seconds=2)
    assert requests[0].model_dump(exclude={"order"}) == requests[1].model_dump(exclude={"order"})
    full = targets()
    refused = press(3, "B", 3)
    await send("trigger", refused)
    assert targets() == full
    assert events["alarm"] == [key(S, "B") | {"reason": "capacity"}]
    for order in (1, 2):
        await send("reply", key(S, "A", order) | {"phase": "received"})
    await until(lambda: not targets())
    for trigger in (first, repeat, refused):
        await send("trigger", trigger)
    assert len(events["audio_request"]) == 2 and not targets()
    await send("trigger", press(4, "C", 4))
    assert len(targets()) == 1 and events["audio_request"][-1]["episode"] == "C"
    await send("reply", key(S, "A") | {"phase": "done"})
    assert len(targets()) == 1
    await send("reply", key(S, "C") | {"phase": "busy"})
    assert not targets() and len(events["alarm"]) == 1


@app_loop
async def test_scoped_control_waits(sheet):
    send, events, save, targets = sheet
    cancel = Cancel(v=1, session=S, episode="A", order=1, op="cancel").model_dump()
    close = Close(v=1, session=S, episode="A", op="close").model_dump()
    await send("trigger", press(1, "A", 1))
    await send("trigger", cancel | {"serial": 2})
    await send("reply", key(S, "A") | {"phase": "done"})
    assert list(targets()) == ["wait3"]
    await save()
    await send("trigger", close | {"serial": 3})
    await send("trigger", close | {"serial": 3})
    assert events["audio_cancel"] == [cancel, close]
    assert len(targets()) == 2
    await send("reply", cancel | {"phase": "cancel_requested"})
    assert list(targets()) == ["wait4"]
    await send("reply", close | {"episode": "B", "phase": "closed"})
    await until(lambda: events["alarm"])
    assert events["alarm"] == [key(S, "A", None, "close")]
    await send("reply", close | {"phase": "closed"})
    await send("trigger", press(4, "A", 1))
    assert len(events["audio_request"]) == 1 and not targets()


@app_loop
async def test_session_rotation_requires_a_fresh_start(sheet):
    send, events, save, targets = sheet
    await send("trigger", press(1, "A", 1))
    await send("audio_ready", {"session": T, "ready": True})
    await send("trigger", press(2, "A", 1))  # obsolete session
    await send("trigger", press(3, "A", 1, T))  # no Start in T
    await save()
    await send("trigger", press(4, "A", 4, T))
    await send("reply", key(T, "A") | {"phase": "received"})
    await until(lambda: events["alarm"])
    assert events["alarm"] == [key(S, "A")]
    assert [p["session"] for p in events["audio_request"]] == [S, T] and not targets()


@app_loop
async def test_interrupted_wait_does_not_invent_a_key(sheet):
    send, events, save, targets = sheet
    await send("trigger", press(1, "A", 1))
    await save(replace_memory=True)
    await send("trigger", press(2, "B", 2))
    assert len(targets()) == 2
    await send("reply", key(S, "B") | {"phase": "done"})
    await until(lambda: events["alarm"])
    assert events["alarm"] == [{"player": PLAYER, "slot": 1, "reason": "interrupted"}]
    assert len(events["audio_request"]) == 2 and not targets()


def test_invalid_source_sequence():
    with pytest.raises(ValueError, match="Start"):
        press(1, "A", 2)


@pytest.mark.parametrize("op", ["cancel", "close"])
@app_loop
async def test_disarm_with_two_pending_plays(sheet, op):
    send, events, save, targets = sheet
    await send("trigger", press(1, "A", 1))
    await send("trigger", press(2, "B", 2))
    pending = targets()
    assert set(pending) == {"wait1", "wait2"}
    cancel = Cancel(v=1, session=S, episode="A", order=1, op="cancel").model_dump()
    close = Close(v=1, session=S, episode="A", op="close").model_dump()
    first, second = (cancel, close) if op == "cancel" else (close, cancel)
    await send("trigger", first | {"serial": 3})
    assert events["audio_cancel"] == [first], events
    await send("trigger", second | {"serial": 4})
    assert events["audio_cancel"] == [first, second]
    assert pending.items() <= targets().items()
    assert not events["alarm"]
    full = targets()
    assert set(full) == {"wait1", "wait2", "wait3", "wait4"}
    await save()
    await send("trigger", second | {"serial": 4})  # redelivery
    await send("trigger", first | {"serial": 5})  # same control key, new deliberate input
    assert targets() == full and not events["alarm"]
    overflow = Close(v=1, session=S, episode="B", op="close").model_dump()
    await send("trigger", overflow | {"serial": 6})
    await send("trigger", overflow | {"serial": 6})
    assert events["audio_cancel"] == [first, second, first, overflow]
    untracked = key(S, "B", None, "close") | {"reason": "receipt_untracked"}
    assert events["alarm"] == [untracked]
    for doc, phase in (
        (overflow, "closed"),
        (close, "dismissed"),
        (close | {"order": 1}, "closed"),
        (cancel, "closed"),
        (cancel | {"session": T}, "cancel_requested"),
        (cancel | {"player": OTHER}, "cancel_requested"),
        (key(S, "A"), "cancel_requested"),
    ):
        await send("reply", doc | {"phase": phase})
    assert targets() == full
    for _ in range(2):
        await send("reply", second | {"phase": "cancel_requested"})
    assert targets() == {**pending, "wait3": full["wait3"]}
    await send("reply", key(S, "B") | {"phase": "busy"})
    await until(lambda: not targets() and len(events["alarm"]) >= 3)
    missing = key(S, "A", first.get("order"), op)
    assert events["alarm"][0] == untracked
    assert sorted(events["alarm"][1:], key=lambda k: k["op"]) == [missing, key(S, "A")]
    await send("trigger", press(7, "C", 7))
    fresh = targets()
    await send("reply", first | {"phase": "cancel_requested"})
    await send("reply", key(S, "A") | {"phase": "dismissed"})
    assert len(fresh) == 1 and targets() == fresh
    await send("reply", key(S, "C") | {"phase": "received"})
    assert not targets() and len(events["alarm"]) == 3
    assert [r["episode"] for r in events["audio_request"]] == ["A", "B", "C"]
