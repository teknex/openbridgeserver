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

    def __init__(self):
        self.calls = []
        self.sockets = set()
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
            f'<ZoneGroupState><ZoneGroups><ZoneGroup Coordinator="{self.uid}" ID="{self.uid}:1">'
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

    async def websocket(self, request):
        ws = web.WebSocketResponse(protocols=("v1.api.smartspeaker.audio",))
        await ws.prepare(request)
        self.sockets.add(ws)
        try:
            async for msg in ws:
                command, options = msg.json()
                self.calls.append(command.get("command", "probe"))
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
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, HOST, 0).start()
    port = runner.addresses[0][1]
    request = requests.Session.request
    connect = aiohttp.ClientSession.ws_connect

    def local_request(session, method, url, **kwargs):
        assert method.lower() == "post" and urlsplit(url).netloc == f"{HOST}:1400"
        session.trust_env = False
        return request(session, method, f"http://{HOST}:{port}{urlsplit(url).path}", **kwargs)

    def local_connect(session, url, **kwargs):
        assert url == URI
        return connect(session, f"ws://{HOST}:{port}/websocket/api", **kwargs)

    monkeypatch.setattr(requests.Session, "request", local_request)
    monkeypatch.setattr(aiohttp.ClientSession, "ws_connect", local_connect)
    try:
        yield device
    finally:
        if device.block:
            device.block.set()
        await runner.cleanup()
        assert not device.sockets
        assert set(device.calls) <= {"GetZoneGroupState", "GetTransportInfo", "GetVolume", "GetMute", "probe", "getGroups"}


async def until(predicate):
    async with asyncio.timeout(3):
        while not predicate():
            await asyncio.sleep(0.01)
