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

Set `playback` to `native` and choose a `volume_limit` (default 30).
Use dedicated STRING objects without transformations, filters or throttling.

| Metric | Direction | Purpose |
| --- | --- | --- |
| `audio_ready` | SOURCE | Current session and admission state |
| `audio_request` | DEST | One complete request for an uploaded MP3 |
| `audio_cancel` | DEST | Cancel an order or close its episode |
| `audio_status` | SOURCE | Result with operation, key, time, phase and reason |

Use one trusted sender and a live API or Logic write. Capture the player,
session, episode, increasing order and deadline at the validated trigger.
Redelivery retains the whole request. A deliberate repeat gets a new order.
The adapter commits the event and its internal number before acting.
Check each operation's matching receipt within one second and warn once
if missing. Disarm immediately even with other receipts pending. A late
cancel echoes the known outcome under its own operation. Never infer
silence from acceptance or replay a missing reply.

A targeted cancellation before delivery excludes just that order. Its
later delivery cannot supersede an earlier order. A newer stage that was
not cancelled in advance still excludes older warnings. At the session
limit OBS rejects new plays with `session_full`. Existing jobs retain their
scoped controls until they finish. Use the next session from `audio_ready`
only for fresh triggers.

See the [caller example](../../../help/en/adapters/sonos.md#sonos-example),
[wire schema](contract.py) and [saved sheet fixture](../../../tests/sonos_sheet.py).
The fixture exercises overlapping waits, save and clean restart. A crash
can lose or duplicate a warning. Recheck the original condition manually.

## Recovery and upgrade

Only a confirmed native AudioClip slot may be used. OBS resolves the media
ID for the player and records the pending effect before loading. It listens
for slot changes during reservation and checks the player again afterwards.
These checks cannot exclude a device change after the last observation.
OBS cancels only the owned clip. An uncertain outcome blocks new playback.
Check the unresolved event separately from the latest request in Admin,
pause the sender, verify the player and stop remaining audio manually.
The administrator action checks the original player and slot and starts
a new session without replay. See [recovery](../../../help/en/adapters/sonos.md#sonos-recovery).

Back up before upgrade. Fixed URL instances become read-only. Old integer
commands and status links stay disabled for local review. Use new catalogue
bindings. Roll back only with writes inhibited and the matching application,
full backup and sheets. Check the player again before resuming.
