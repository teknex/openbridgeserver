"""SoCo service calls must accept explicit arguments and fresh, bounded reads."""

import asyncio

from soco import SoCo

from tests.sonos_player import HOST, PLAYER, synthetic_player  # noqa: F401


async def test_player_service_reads(player):
    def read():
        speaker = SoCo(HOST)
        get = speaker.renderingControl.GetVolume
        channel = [("InstanceID", 0), ("Channel", "Master")]
        return (
            speaker.zoneGroupTopology.GetZoneGroupState([], timeout=2)["ZoneGroupState"],
            speaker.avTransport.GetTransportInfo([("InstanceID", 0)], timeout=2)["CurrentTransportState"],
            get(channel, timeout=2)["CurrentVolume"],
            speaker.renderingControl.GetMute(channel, timeout=2)["CurrentMute"],
        )

    topology, transport, volume, mute = await asyncio.to_thread(read)
    assert PLAYER in topology
    assert (transport, volume, mute) == ("PLAYING", "24", "0")
    player.volume = 32
    assert (await asyncio.to_thread(read))[2] == "32"
