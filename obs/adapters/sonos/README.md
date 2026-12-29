# Local Sonos player

Add one **SONOS** instance per player. Use a fixed IPv4 address and the
expected player ID from the device's UPnP identifier (omit the `uuid:`
prefix). The room name can change. If the address changes, edit the host
and keep the ID. The connection test verifies ordinary player state.

Example instance config with synthetic values

```json
{"host": "192.0.2.10", "player_id": "RINCON_00112233445501400", "poll_interval": 30}
```

Create a datapoint per reading and select the player and metric in the
binding form. The equivalent binding body for an INTEGER volume point is

```json
{
  "adapter_instance_id": "12345678-1234-4234-8234-123456789abc",
  "direction": "SOURCE",
  "config": {"metric": "volume"}
}
```

| Metric | OBS type | Meaning |
| --- | --- | --- |
| `available` | BOOLEAN | The last state poll verified the player and completed successfully |
| `transport` | STRING | Local transport state, e.g. `PLAYING` or `STOPPED` |
| `volume` | INTEGER | Player volume from 0 to 100 |
| `mute` | BOOLEAN | Player mute state |
| `group_members` | STRING | Sorted comma-separated player IDs, including this player |
| `audio_clip` | STRING | `supported`, `unsupported` or `unknown` |

A single poller checks the player ID before and after reading state from
the configured address. A mismatch discards the entire sample. The poller
never follows group members or queries the coordinator instead. Values publish on
change, including quality changes. A failed state read or ID mismatch
publishes `available=false`, clears the other state readings with bad
quality and sets AudioClip to `unknown` with uncertain quality. The next
successful poll restores fresh values. Polls are 5–3600 seconds apart
(default 30). There are no subscriptions or device writes.

Only an enabled AudioClip binding triggers the additional WebSocket
query. A successful read of the matching player's capability list without
`AUDIO_CLIP` means `unsupported`. A missing or failed read means `unknown`
and leaves the other metrics intact. This measures advertised capability
only. Some S1 players omit the full household ID from the initial reply.
If known, supply it as optional `household_id`. The released client has no
automatic status fallback. No cloud credentials are required.

## Dependencies and verification

Tested minimums on Python 3.14 are SoCo 0.33.4 (MIT), sonos-websocket
0.2.0 (MIT) and aiohttp 3.14.5 (Apache-2.0 and MIT). SoCo's public service
actions allow explicit timeouts and a fresh topology on every poll.
The WebSocket client's public `get_groups()` exposes player capabilities.
Use a trusted LAN. UPnP uses HTTP and the WebSocket library disables
certificate verification. An ID check detects replacement but cannot
authenticate a device.

Run from the checkout root with the development dependencies installed.

```sh
tools/with-venv pytest tests/adapters/test_sonos.py tests/contracts/test_soco_contract.py tests/contracts/test_sonos_websocket_contract.py --cov=obs.adapters.sonos --cov-branch --cov-report=term-missing
tools/with-venv pytest tests/integration/test_sonos_adapter_api.py
```

The tests use synthetic SOAP and WebSocket endpoints on loopback. The
integration test also uses the standard Docker Mosquitto fixture and a
temporary OBS database. They do not verify device TLS, firmware behaviour
or playback on S1 or S2.
