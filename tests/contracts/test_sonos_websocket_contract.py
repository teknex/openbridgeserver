"""The public groups API returns capabilities and respects session ownership."""

import aiohttp
from sonos_websocket import SonosWebsocket

from tests.sonos_player import HOST, PLAYER, URI, synthetic_player  # noqa: F401


async def test_read_groups_with_supplied_household(player):
    async with aiohttp.ClientSession() as session:
        client = SonosWebsocket(HOST, household_id="Sonos_test", session=session, timeout=2)
        try:
            header, body = await client.get_groups()
            assert header["success"] is True
            assert client.uri == URI
            assert body["players"] == [{"id": PLAYER, "websocketUrl": URI, "capabilities": ["AUDIO_CLIP"]}]
        finally:
            await client.close()
        assert not session.closed and not player.sockets
    assert player.calls == ["getGroups"]
