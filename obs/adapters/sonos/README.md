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
(default 30). Instances are read-only by default.

During polling, catalogue mode or an enabled `audio_clip` binding triggers a WebSocket
query. A successful read of the matching player's capability list without
`AUDIO_CLIP` means `unsupported`. A missing or failed read means `unknown`
and leaves the other metrics intact. This measures advertised capability
only. Some S1 players omit the full household ID from the initial reply.
If known, supply it as optional `household_id`. The released client has no
automatic status fallback. No cloud credentials are required.

## Catalogue announcements

Set `playback` to `native` with `clip_enabled` false. Set `volume_limit` (default 30).
Use dedicated STRING DEST `audio_request` and `audio_cancel` objects and
STRING SOURCE `audio_ready` and `audio_status`. Admin reads the binding schema's
metrics to display the type, direction and prerequisite for all thirteen metrics.
Use the [integrated example](../../../help/en/adapters/sonos.md#sonos-example)
for overlapping requests, targeted cancellation and separate receipt timers.

[The saved sheet](../../../tests/sonos_sheet.py) is an executable example with
standard blocks. Pass UUIDs of the trigger, status and warning STRING objects
to `receipt_graph`, the expected player ID as `player` and a map of
`audio_request`, `audio_cancel` and `audio_ready` UUIDs as `outputs`. Omitting
`outputs` builds a passive watcher for an already scoped, deduplicated stream.
Use just one path per player.

The synthetic source stamps each input once. It persists an increasing serial
per player across sessions. Start chooses an unused episode token and records
the first press serial in `first`. Repeats keep that value. `Press.trigger()`
normalises the original timestamp to UTC for the restricted script, including
the next calendar date for rollover. A control carries the exact validated
Cancel or Close fields plus its source serial. The sheet consumes each serial
once, increments the active episode's order and constructs the wire request.
Only the current episode accepts more presses. Older waits and targeted
controls retain their own scope. New Start tokens and serials come from the
trusted caller. Raw signal validation, concurrent issuers and abrupt failure
of caller storage are outside the example.

Two persisted slots track play receipts. Two more track cancel and close.
A play needs a free play slot or the sheet refuses it with a keyed
`capacity` warning. A validated control goes directly to `audio_cancel`
once per new serial, independent of all timers. Repeating an outstanding
control key shares its original deadline. If both control slots are busy,
a different control still goes out with an immediate `receipt_untracked`
warning. Inspect the player and pending cleanup. Never retry automatically.

Each slot retains its key in Memory until a matching receipt or expiry.
The dedicated status object identifies the player. A valid phase for the
stored operation is required. A timeout emits the original key. A second
Memory tracks the Countdown's running output so a lost key still reserves
the slot and raises `interrupted` at expiry. Drain pending waits before
replacing an older two-slot example.

The first matching native disarm starts the cleanup budget, including
time waiting for the load ID. Further controls cannot extend it. Only
cancel the owned ID. Acknowledgement alone leaves cleanup pending.
Without terminal evidence OBS reports `unknown` and blocks further
playback until recovery. Verify the player before releasing the block.

One issuer freezes session, episode, order, UTC deadline, priority (0–255),
recording ID and integer volume. Use version 1 JSON up to 2048 UTF-8 bytes.
Orders are positive integers below 2⁵³. Use 1–64 ASCII letters, digits,
underscores or hyphens for the episode. Redeliver the same request unchanged.
A higher priority may interrupt only after successful media and eligibility checks.
Wait for matching terminal evidence. Recheck the deadline after waits.
Never infer audible output from a reply. Ordinary transport control is
unavailable because even a marker can be copied along with the source.

Use authenticated API or Logic writes. MQTT /set, initialisation and direct
binding seeds have no live command authority. Do not construct a new request
from untrusted, cached or debug values. Session changes invalidate all old
requests. Keep private playback URLs out of objects. The player needs LAN access
to the configured Audio endpoint. Check [delivery](../../../help/en/settings/audio.md)
if browser preview works but the speaker stays silent.

## Fixed native AudioClip

**sonos-websocket 0.2.0 supports readings only.** OBS rejects playback
configuration unless the client exposes `SonosCommandOutcomeUnknown`.
Use a verified client that sends each clip command once, validates replies
and discards ambiguous connections. The client currently consumes events
while waiting for replies. OBS captures them via aiohttp's
`ws_response_class` on the same socket, with a single reader.

Add these fields to the instance configuration. The player must be able to
fetch the URL. Use a trusted HTTP(S) URL without credentials or secrets.
Set an explicit clip volume from 1 to 100.

```json
{"clip_enabled": true, "clip_url": "https://media.example.org/chime.mp3", "clip_volume": 17}
```

Create three separate datapoints. Use the binding body above with the
corresponding direction and metric. Leave transformations and throttling off.

| Metric | Direction | OBS type | Example |
| --- | --- | --- | --- |
| `clip_play` | DEST | INTEGER | Write `42` to request the configured clip |
| `clip_cancel` | DEST | INTEGER | Write `42` to cancel only that request |
| `clip_status` | SOURCE | STRING | Read `42:active` or follow the value events |

Use increasing positive integers below 2⁵³ per instance. OBS records the
highest play number in SQLite before contacting the device. It ignores
old numbers across restarts. A new number during playback yields `busy`
and consumes that number. Nothing gets queued. Use a fresh number for a
deliberate new request. A successful datapoint write only submits a request.

If cancel arrives before play, OBS remembers the exact number for that
instance in SQLite. A later play with that number is ignored silently,
even after a restart with the same database and instance ID. For example,
cancelling 9 while 1 is active leaves 1 running and still allows 2.
The cancellation and any delayed play for 9 leave the play sequence and
current status unchanged.

Each distinct cancelled number above the highest consumed play number
uses one row. Repeated cancellations share that row. OBS removes the row
once a higher play number makes it redundant. There is no time expiry or
fixed eviction limit. Only cancel numbers actually issued by your caller
to avoid accumulating unused future numbers.

- OBS checks identity, solo membership, mute and capability afresh. It
  subscribes and checks the initial status before loading. An uncertain,
  busy or ineligible player yields `skipped`. A load refusal yields `rejected`.
- `accepted` confirms the load reply. Matching events yield `active` and
  `done`, `done_without_active`, `error`, `interrupted` or `dismissed`.
  A subscriber can submit the next request immediately on `done`.
- Cancelling an existing request before sending yields `cancelled_before_load`.
  During loading, OBS waits for the returned clip ID. Only that ID can be
  cancelled, once.
  `cancel_accepted` and `cancel_rejected` describe the reply. Only a matching
  `dismissed` event confirms dismissal.
- `load_unknown` or `cancel_unknown` means a command may have taken effect.
  OBS treats a reply naming the wrong command as unknown and never uses
  a clip ID from such a reply. A matching `dismissed` event can follow
  `cancel_unknown` even if the reply timed out.
  A missing terminal event after 60 seconds or a lost subscription yields
  `status_unknown`. OBS never retries or switches to ordinary playback.
  Reloading bindings or disabling first inhibits requests and attempts bounded
  owned cancellation. A clip already sent can still play to completion.
  Uncertain effects block playback across restarts and replacement instances.
  Follow [recovery](../../../help/en/adapters/sonos.md#sonos-recovery) before
  releasing a hold. Upgrading a fixed setup or restoring a backup requires
  verification of the sender's highest issued number, including cancellations.

## Dependencies and verification

Tested read-only minimums on Python 3.14 are SoCo 0.33.4 (MIT), sonos-websocket
0.2.0 (MIT) and aiohttp 3.14.5 (Apache-2.0 and MIT). SoCo's public service
actions allow explicit timeouts and a fresh topology on every poll.
The WebSocket client's public `get_groups()` exposes player capabilities.
Use a trusted LAN. UPnP uses HTTP and the WebSocket library disables
certificate verification. An ID check detects replacement but cannot
authenticate a device.

Run from the checkout root with the development dependencies installed.

```sh
tools/with-venv pytest tests/adapters/test_sonos*.py tests/contracts/test_soco_contract.py tests/contracts/test_sonos_websocket_contract.py --cov=obs.adapters.sonos --cov-branch --cov-report=term-missing
tools/with-venv pytest tests/integration/test_sonos*.py
```

Run with both clients. The released client skips playback cases and must
reject opt-in configuration. The tests use synthetic SOAP and WebSocket endpoints on loopback. The
integration test also uses the standard Docker Mosquitto fixture and a
temporary OBS database. They do not verify device TLS, firmware behaviour
or playback on S1 or S2.
