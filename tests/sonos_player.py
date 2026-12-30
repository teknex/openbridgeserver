"""An isolated player serving real SoCo SOAP requests and sonos-websocket frames."""

import asyncio
from contextlib import asynccontextmanager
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
    host = HOST
    offline = False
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
    source = "queue"
    marker = ""
    queue = ("first", "second")
    strip_marker = False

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
        if self.offline:
            raise web.HTTPServiceUnavailable
        if self.block:
            self.waiting.set()
            await self.block.wait()
        peer = f'<ZoneGroupMember UUID="{OTHER}" Location="http://127.0.0.2:1400/xml/device_description.xml"/>' if self.peer else ""
        topology = (
            f'<ZoneGroupState><ZoneGroups><ZoneGroup Coordinator="{self.coordinator or self.uid}" ID="{self.uid}:1">'
            f'{peer}<ZoneGroupMember UUID="{self.uid}" ZoneName="{self.name}" Location="http://{self.host}:1400/xml/device_description.xml"/>'
            "</ZoneGroup></ZoneGroups></ZoneGroupState>"
        )
        if action == "SetAVTransportURI":
            from xml.etree import ElementTree

            body = ElementTree.fromstring(await request.read())
            self.source = body.findtext(".//CurrentURI")
            self.marker = "" if self.strip_marker else body.findtext(".//CurrentURIMetaData")
        result = {
            "SetAVTransportURI": "",
            "GetMediaInfo": f"<CurrentURI>{escape(self.source)}</CurrentURI><CurrentURIMetaData>{escape(self.marker)}</CurrentURIMetaData>",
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
                    player = {"id": self.websocket_id, "websocketUrl": URI.replace(HOST, self.host), "capabilities": self.capabilities}
                    await ws.send_json([{"success": self.success}, {"players": [player]}])
        finally:
            self.sockets.remove(ws)
        return ws


@pytest_asyncio.fixture(name="player", loop_scope="function")
async def synthetic_player(monkeypatch):
    async with loopback_player(monkeypatch) as device:
        yield device


@asynccontextmanager
async def loopback_player(monkeypatch):
    """Route only the two documented fixed ports to an ephemeral loopback site."""
    device = Player()
    app = web.Application()
    device.players = {HOST: device}

    def route(handler):
        async def dispatch(request):
            return await handler(device.players[request.match_info["host"]], request)

        return dispatch

    app.router.add_post("/{host}/{path:.+}/Control", route(Player.soap))
    app.router.add_get("/{host}/websocket/api", route(Player.websocket))
    app.router.add_get("/{host}/status/zp", route(Player.status))
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, HOST, 0).start()
    port = runner.addresses[0][1]
    request = requests.Session.request
    connect = aiohttp.ClientSession.ws_connect
    get = aiohttp.ClientSession.get

    def local_status(session, url, **kwargs):
        host = urlsplit(url).hostname
        assert host in device.players and url == f"http://{host}:1400/status/zp" and not kwargs["allow_redirects"]
        return get(session, f"http://{HOST}:{port}/{host}/status/zp", **kwargs)

    def local_request(session, method, url, **kwargs):
        host = urlsplit(url).hostname
        assert host in device.players and method.lower() == "post" and urlsplit(url).netloc == f"{host}:1400"
        session.trust_env = False
        return request(session, method, f"http://{HOST}:{port}/{host}{urlsplit(url).path}", **kwargs)

    def local_connect(session, url, **kwargs):
        host = urlsplit(url).hostname
        assert host in device.players and url == URI.replace(HOST, host)
        return connect(session, f"ws://{HOST}:{port}/{host}/websocket/api", **kwargs)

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
        assert set(device.calls) <= allowed | {
            "GetMediaInfo",
            "SetAVTransportURI",
            "GetZoneGroupState",
            "GetTransportInfo",
            "GetVolume",
            "GetMute",
            "probe",
            "getGroups",
        }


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
    recording = None

    def __init__(self, player):
        self.player_id = player.uid
        player.peer = False
        player.clip_handler = self.handle

    async def handle(self, ws, command, options):
        assert command["playerId"] == self.player_id and command["householdId"] == "Sonos_test"
        if command["command"] == "subscribe":
            self.socket = ws
            frames = [self.initial, self.subscribe]
            if not self.initial_first:
                frames.reverse()
        elif command["command"] == "loadAudioClip":
            assert ws is self.socket
            if self.recording:
                await self.recording(options)
            else:
                assert options["volume"] == CLIP_CONFIG["clip_volume"] and options["streamUrl"] == CLIP_CONFIG["clip_url"]
            frames = [*self.before_load, self.load, *self.after_load]
        else:
            assert command["command"] == "cancelAudioClip" and ws is self.socket
            frames = [*self.before_cancel, self.cancel, *self.after_cancel]
        for frame in frames:
            if frame == "close":
                await ws.close()
            elif frame is not None:
                await ws.send_json(frame)
