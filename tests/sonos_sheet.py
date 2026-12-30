"""Saved OBS example for one player's dedicated, unfiltered STRING objects."""

from datetime import UTC, timedelta

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from tests.sonos_player import PLAYER
from tests.unit.conftest import edge, node


class Press(BaseModel):
    """A trusted source gives every deliberate event a new serial and preserves it on redelivery."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)
    serial: int = Field(gt=0, lt=2**53)
    first: int = Field(gt=0, lt=2**53)
    session: str = Field(pattern=r"^[0-9a-f]{32}$")
    episode: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    at: AwareDatetime
    media_id: str = Field(pattern=r"^clip_[0-9a-f]{32}$")
    volume: int = Field(ge=1, le=100)
    priority: int = Field(ge=0, le=255)

    def trigger(self):
        if self.first > self.serial:
            raise ValueError("Start must precede the press")
        at = self.at.astimezone(UTC)
        return self.model_dump(exclude={"at"}) | {
            "date": at.date().isoformat(),
            "tomorrow": (at.date() + timedelta(days=1)).isoformat(),
            "seconds": at.hour * 3600 + at.minute * 60 + at.second,
            "micros": at.microsecond,
        }


_ISSUE = """
x, prior, ready = inputs['in1'], inputs['in2'], inputs['in3']
state = prior or {'serial': 0, 'scope': None, 'order': 0}
request = None
if x and x['serial'] > state['serial']:
    state = {**state, 'serial': x['serial']}
    if ready and x['session'] == ready['session']:
        scope = {'v': 1, 'session': x['session'], 'episode': x['episode']}
        if 'op' in x:
            request = {**scope, 'op': x['op']}
            if x['op'] == 'cancel':
                request['order'] = x['order']
            elif scope == state['scope']:
                state['scope'] = None
        elif x['first'] == x['serial'] or scope == state['scope']:
            order = state['order'] + 1 if scope == state['scope'] else 1
            state = {'serial': x['serial'], 'scope': scope, 'order': order}
            end = x['seconds'] + 2
            day = x['date'] if end < 86400 else x['tomorrow']
            deadline = f"{day}T{end//3600%24:02}:{end//60%60:02}:{end%60:02}.{x['micros']:06}Z"
            request = {**scope, 'order': order, 'start_by': deadline,
                       'media_id': x['media_id'], 'priority': x['priority'], 'volume': x['volume']}
result = [state, request]
"""

_KEY = """
x = inputs['in1']
if x:
    result = {'player': inputs['in2'], 'session': x['session'], 'episode': x['episode'],
              'op': x['op'] if 'op' in x else 'play', 'order': x['order'] if 'order' in x else None}
"""

_SLOT = """
key, a, b = inputs['in1'], inputs['in2'], inputs['in3']
if key and key != a and key != b:
    result = {first} if not a else {second} if not b else -1
"""

_MATCH = """
key, reply = inputs['in1'], inputs['in2']
result = False
if inputs['in3'] and key and reply and 'phase' in reply and 'op' in reply and reply['op'] == key['op']:
    order = reply['order'] if 'order' in reply else None
    # The restricted script lacks type(). Reject e.g. True, 1.0 and "1" for order 1.
    phases = ('received','accepted','active','done','done_without_active','interrupted','dismissed',
              'cancelled_before_load','cancel_accepted','cancel_rejected','busy','skipped','failed')
    if key['op'] == 'cancel':
        phases = ('cancel_requested','cancelled_before_load','done','done_without_active','interrupted','dismissed','busy','skipped','failed')
    elif key['op'] == 'close':
        phases = ('cancel_requested','closed')
    result = (reply['phase'] in phases + ('unknown','rejected')
        and ('player' not in reply or reply['player'] == key['player'])
        and 'session' in reply and reply['session'] == key['session']
        and 'episode' in reply and reply['episode'] == key['episode']
        and str(order) == str(key['order']) and order == key['order'])
"""


def receipt_graph(trigger, reply, alarm, *, player=PLAYER, outputs=None):
    """A slot is occupied until Countdown emits aborted or finished, even across reload."""
    nodes = [
        node("send", "datapoint_read", {"datapoint_id": trigger}),
        node("reply", "datapoint_read", {"datapoint_id": reply}),
        node("seconds", "const_value", {"data_type": "number", "value": "1"}),
        node("player", "const_value", {"data_type": "string", "value": player}),
    ]
    edges = []

    def wire(source, target, handle):
        edges.append(edge(source[0], target, source[1], handle) | {"id": f"{target}-{handle}"})

    def script(name, code, *sources):
        nodes.append(node(name, "python_script", {"script": code.strip()}))
        for i, source in enumerate(sources, 1):
            wire(source, name, f"in{i}")
        return name, "result"

    def write(name, point, value, pulse):
        nodes.append(node(name, "datapoint_write", {"datapoint_id": point}))
        wire(value, name, "value")
        wire(pulse, name, "trigger")

    for src in ("send", "reply"):
        nodes.append(node(src + "Json", "json_extractor", {"json_path": "."}))
        wire((src, "value"), src + "Json", "data")
    command = script("command", "result = inputs['in1'] if inputs['in2'] else None", ("sendJson", "value"), ("send", "changed"))
    if outputs:
        nodes.extend(
            [
                node("issuer", "memory", {"data_type": "auto"}),
                node("ready", "datapoint_read", {"datapoint_id": outputs["audio_ready"]}),
                node("readyJson", "json_extractor", {"json_path": "."}),
            ]
        )
        wire(("ready", "value"), "readyJson", "data")
        issue = script("issue", _ISSUE, command, ("issuer", "out"), ("readyJson", "value"))
        state = script("state", "result = inputs['in1'][0]", issue)
        wire(state, "issuer", "in")
        command = script("request", "result = inputs['in1'][1]", issue)
    key = script("key", _KEY, command, ("player", "value"))
    # If an edit loses a key while its timer survives, keep the slot reserved.
    # Memory breaks the feedback path from Countdown back to its own Start.
    slots = range(1, 5)
    occupied = []
    for i in slots:
        busy = f"busy{i}"
        nodes.append(node(busy, "memory", {"data_type": "bool"}))
        wire((f"wait{i}", "running"), busy, "in")
        wire((f"release{i}", "out"), busy, "reset")
        occupied.append(script(f"held{i}", "result = inputs['in1'] or inputs['in2']", (f"key{i}", "out"), (busy, "out")))

    # Reserve independent pairs. Control delivery must never depend on a free timer.
    control = script("control", "result = bool(inputs['in1'] and inputs['in1']['op'] != 'play')", key)
    play_slot = script("playSlot", _SLOT.format(first=1, second=2), key, *occupied[:2])
    control_slot = script("controlSlot", _SLOT.format(first=3, second=4), key, *occupied[2:])
    slot = script("slot", "result = inputs['in2'] if inputs['in1'] else inputs['in3']", control, control_slot, play_slot)
    if outputs:
        play = script("play", "result = inputs['in1'] in (1,2)", slot)
        write("audio_request", outputs["audio_request"], command, play)
        write("audio_cancel", outputs["audio_cancel"], command, control)
    full = script("full", "result = inputs['in1'] == -1", slot)
    problem = script(
        "capacity",
        "result = {**inputs['in1'], 'reason':'receipt_untracked' if inputs['in2'] else 'capacity'} if inputs['in1'] else None",
        key,
        control,
    )
    write("overflow", alarm, problem, full)
    for i in slots:
        timer = f"wait{i}"
        memory = f"key{i}"
        reset = f"release{i}"
        nodes.extend(
            [
                node(memory, "memory", {"data_type": "auto"}),
                node(timer, "countdown", {"restart_policy": "ignore"}),
                node(reset, "or"),
            ]
        )
        start = script(f"start{i}", f"result = inputs['in1'] == {i}", slot)
        capture = script(f"capture{i}", "result = inputs['in1'] if inputs['in2'] else inputs['in3']", key, start, (memory, "out"))
        stop = script(f"stop{i}", _MATCH, (memory, "out"), ("replyJson", "value"), ("reply", "changed"))
        wire(capture, memory, "in")
        wire((timer, "finished"), reset, "in1")
        wire((timer, "aborted"), reset, "in2")
        wire((reset, "out"), memory, "reset")
        wire(start, timer, "start")
        wire(("seconds", "value"), timer, "seconds")
        wire(stop, timer, "stop")
        warning = script(
            f"warning{i}",
            f"result = inputs['in1'] or {{'reason':'interrupted','player':inputs['in2'],'slot':{i}}}",
            (memory, "out"),
            ("player", "value"),
        )
        write(f"missing{i}", alarm, warning, (timer, "finished"))
    for i, n in enumerate(nodes):
        n["position"] = {"x": (i % 5) * 300, "y": (i // 5) * 220}
    return {"nodes": nodes, "edges": edges}
