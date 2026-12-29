"""An isolated player serving real SoCo SOAP requests and sonos-websocket frames."""

import asyncio
from urllib.parse import urlsplit
from xml.sax.saxutils import escape

import aiohttp
import pytest_asyncio
import requests
from aiohttp import web

HOST = "127.0.0.1"
PLAYER = "RINCON_00112233445501400"
OTHER = "RINCON_00112233446601400"
CONFIG = {"host": HOST, "player_id": PLAYER}
CLIP_CONFIG = CONFIG | {"clip_enabled": True, "clip_volume": 17, "clip_url": "https://media.example.org/chime.mp3"}
URI = f"wss://{HOST}:1443/websocket/api"


class Player:
    uid = PLAYER
    name = "Studio"
    volume = 24
    mute = 0
    transport = "PLAYING"
    peer = True
    capabilities = ("AUDIO_CLIP",)
    websocket_id = PLAYER
    household = "Sonos_test"
    success = True
    silent = False
    replace_on = None
    control_id = None
    coordinator = None
    clip_handler = None

    def __init__(self):
        self.calls = []
        self.sockets = set()
        self.clips = []
        self.status_reads = 0
        self.block = None
        self.waiting = asyncio.Event()

    async def soap(self, request):
        service, action = request.headers["SOAPACTION"].split("#")
        self.calls.append(action)
        if action == self.replace_on:
            self.uid = self.websocket_id = OTHER
            self.peer = False
            self.volume = 97
            self.mute = 1
        if self.block:
            self.waiting.set()
            await self.block.wait()
        peer = f'<ZoneGroupMember UUID="{OTHER}" Location="http://127.0.0.2:1400/xml/device_description.xml"/>' if self.peer else ""
        topology = (
            f'<ZoneGroupState><ZoneGroups><ZoneGroup Coordinator="{self.coordinator or self.uid}" ID="{self.uid}:1">'
            f'{peer}<ZoneGroupMember UUID="{self.uid}" ZoneName="{self.name}" Location="http://{HOST}:1400/xml/device_description.xml"/>'
            "</ZoneGroup></ZoneGroups></ZoneGroupState>"
        )
        result = {
            "GetZoneGroupState": f"<ZoneGroupState>{escape(topology)}</ZoneGroupState>",
            "GetTransportInfo": f"<CurrentTransportState>{self.transport}</CurrentTransportState>",
            "GetVolume": f"<CurrentVolume>{self.volume}</CurrentVolume>",
            "GetMute": f"<CurrentMute>{self.mute}</CurrentMute>",
        }[action]
        return web.Response(
            content_type="text/xml",
            text=(
                '<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>'
                f'<u:{action}Response xmlns:u="{service}">{result}</u:{action}Response></s:Body></s:Envelope>'
            ),
        )

    async def status(self, request):
        self.status_reads += 1
        if not self.control_id:
            raise web.HTTPNotFound
        return web.Response(text=f"<ZonePlayer><HouseholdControlID>{self.control_id}</HouseholdControlID></ZonePlayer>")

    async def websocket(self, request):
        ws = web.WebSocketResponse(protocols=("v1.api.smartspeaker.audio",))
        await ws.prepare(request)
        self.sockets.add(ws)
        try:
            async for msg in ws:
                command, options = msg.json()
                self.calls.append(command.get("command", "probe"))
                if command.get("namespace") == "audioClip:1" and self.clip_handler:
                    self.clips.append((command, options))
                    await self.clip_handler(ws, command, options)
                    continue
                assert options == {}
                if self.silent:
                    continue
                if not command:
                    await ws.send_json([{"success": False, "householdId": self.household}, {}])
                else:
                    assert command == {"namespace": "groups:1", "command": "getGroups", "householdId": "Sonos_test"}
                    player = {"id": self.websocket_id, "websocketUrl": URI, "capabilities": self.capabilities}
                    await ws.send_json([{"success": self.success}, {"players": [player]}])
        finally:
            self.sockets.remove(ws)
        return ws


@pytest_asyncio.fixture(name="player", loop_scope="function")
async def synthetic_player(monkeypatch):
    """Route only the two documented fixed ports to an ephemeral loopback site."""
    device = Player()
    app = web.Application()
    app.router.add_post("/{path:.+}/Control", device.soap)
    app.router.add_get("/websocket/api", device.websocket)
    app.router.add_get("/status/zp", device.status)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, HOST, 0).start()
    port = runner.addresses[0][1]
    request = requests.Session.request
    connect = aiohttp.ClientSession.ws_connect
    get = aiohttp.ClientSession.get

    def local_status(session, url, **kwargs):
        assert url == f"http://{HOST}:1400/status/zp" and not kwargs["allow_redirects"]
        return get(session, f"http://{HOST}:{port}/status/zp", **kwargs)

    def local_request(session, method, url, **kwargs):
        assert method.lower() == "post" and urlsplit(url).netloc == f"{HOST}:1400"
        session.trust_env = False
        return request(session, method, f"http://{HOST}:{port}{urlsplit(url).path}", **kwargs)

    def local_connect(session, url, **kwargs):
        assert url == URI
        return connect(session, f"ws://{HOST}:{port}/websocket/api", **kwargs)

    monkeypatch.setattr(requests.Session, "request", local_request)
    monkeypatch.setattr(aiohttp.ClientSession, "ws_connect", local_connect)
    monkeypatch.setattr(aiohttp.ClientSession, "get", local_status)
    try:
        yield device
    finally:
        if device.block:
            device.block.set()
        await runner.cleanup()
        assert not device.sockets
        allowed = {"subscribe", "loadAudioClip", "cancelAudioClip"} if device.clip_handler else set()
        assert set(device.calls) <= allowed | {"GetZoneGroupState", "GetTransportInfo", "GetVolume", "GetMute", "probe", "getGroups"}


async def until(predicate):
    async with asyncio.timeout(3):
        while not predicate():
            await asyncio.sleep(0.01)


def snapshot(*events, **scope):
    return [{"type": "audioClipStatus", "namespace": "audioClip:1", **scope}, {"audioClips": [{"id": i, "status": s} for i, s in events]}]


class AudioPlayer:
    """Script the order of real frames, including missing replies and status races."""

    initial = snapshot(("old", "DONE"))
    subscribe = ({"response": "subscribe", "success": True}, {})
    load = ({"success": True}, {"id": "owned"})
    cancel = ({"success": True}, {})
    before_load = ()
    after_load = (snapshot(("owned", "ACTIVE")),)
    before_cancel = ()
    after_cancel = (snapshot(("owned", "DISMISSED")),)
    initial_first = True
    socket = None

    def __init__(self, player):
        player.peer = False
        player.clip_handler = self.handle

    async def handle(self, ws, command, options):
        assert command["playerId"] == PLAYER and command["householdId"] == "Sonos_test"
        if command["command"] == "subscribe":
            self.socket = ws
            frames = [self.initial, self.subscribe]
            if not self.initial_first:
                frames.reverse()
        elif command["command"] == "loadAudioClip":
            assert ws is self.socket and options["volume"] == CLIP_CONFIG["clip_volume"] and options["streamUrl"] == CLIP_CONFIG["clip_url"]
            frames = [*self.before_load, self.load, *self.after_load]
        else:
            assert command["command"] == "cancelAudioClip" and ws is self.socket
            frames = [*self.before_cancel, self.cancel, *self.after_cancel]
        for frame in frames:
            if frame == "close":
                await ws.close()
            elif frame is not None:
                await ws.send_json(frame)
