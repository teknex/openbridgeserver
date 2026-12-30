# Sonos announcements {#adapter-sonos}

Add a **SONOS** instance for each player under **Adapters**. Enter its reserved IPv4 address and the stable UPnP ID starting with `RINCON_` (omit `uuid:`). Keep the ID when the address changes. Use a trusted LAN. A matching ID cannot authenticate the device. **Test connection** reads identity and state. It never plays audio or proves that a recording is reachable.

Polling defaults to 30 seconds (5–3600). Admin shows the most recent successful check separately from the last state change. Open a linked object to inspect its bindings and Logic usage. You only see objects and sheets you may read.

## Choose one mode {#sonos-bindings}

Leave playback off for read-only use. For announcements select **Catalogue AudioClip** and set the volume ceiling (default 30, maximum 100). Only one enabled writer may control a player. Ordinary playback stays disabled because OBS cannot reliably detect a change of source ownership.

Create one object per metric. Select the instance and metric in the binding form. SOURCE means read from Sonos, DEST means send to Sonos. Leave formula, mapping, change filters, delta and throttle off for commands and replies. Use dedicated objects and a single authorised sender. MQTT /set and cached seeds cannot send commands.

| Metric | Direction and type | Meaning |
| --- | --- | --- |
| `available` | SOURCE BOOLEAN | Last identity and state check succeeded |
| `transport` | SOURCE STRING | Playback state |
| `volume` | SOURCE INTEGER | Base level 0–100 |
| `mute` | SOURCE BOOLEAN | Muted |
| `group_members` | SOURCE STRING | Sorted player IDs |
| `audio_clip` | SOURCE STRING | supported, unsupported or unknown |
| `audio_request`, `audio_cancel` | DEST STRING | One catalogue request or cancellation as JSON |
| `audio_ready`, `audio_status` | SOURCE STRING | Session and readiness, or event result |

A failed state check makes availability false, other readings bad and capability unknown with uncertain quality. A failed capability check alone leaves readings usable. Check SoCo for missing state and the pinned WebSocket client for missing playback. Verify solo membership, mute, explicit AudioClip support and the full household ID. OBS never regroups, unmutes or switches modes.

## Two presses and a missing result {#sonos-example}

Upload an MP3 in [Settings → Audio](../settings/audio#settings-audio). Copy its ID. Use the same recording on several players with a separate request for each. The sender must freeze the complete request at the live trigger. For Studio, copy the current session from `audio_ready`, choose a fresh episode and set `start_by` to trigger time plus 2 seconds UTC (up to 5 for takeover). Replace all sample values.

```json
{"v":1,"session":"0123456789abcdef0123456789abcdef","episode":"A","order":1,"start_by":"2027-01-15T12:00:05Z","priority":10,"media_id":"clip_7f210123456789abcdef0123456789ab","volume":24}
```

Use a dedicated internal STRING input, external writes off. Wire Read Object **value → value** and **changed → trigger** to Write Object on `audio_request`. Disable both change filters. Only feed already validated, complete requests from a trusted live sender. The changed pulse alone cannot establish quality or freshness. Never regenerate a deadline on a timer, save or reconnect.

After completion press again with order 2 and its own deadline. Redelivery repeats the original bytes. To cancel 2, send the following to `audio_cancel`. To close A change `op` to `close` and remove `order`. An early cancellation protects only that order. Close blocks all later A requests. Start B with order 1. After 15 seconds idle use a fresh episode. A repeat must start before idle expiry, even while a full session drains. OBS checks the five-second maximum on receipt. Time spent waiting for storage counts against the original start deadline.

```json
{"v":1,"session":"0123456789abcdef0123456789abcdef","episode":"A","order":2,"op":"cancel"}
```

If you cancel A/2 before delivery, even two copies of A/2 leave A/1 and A/3 eligible. Once A/3 supersedes an earlier warning, that warning stays skipped.

If you see `session_full`, OBS is finishing existing work. You can still cancel or close it using the original session. Wait for the new session in `audio_ready` and use it only for fresh triggers. For `occupied`, check what else is playing. OBS leaves other audio alone.

### Check each receipt

Remember the player, session, episode, order and operation before sending. Track overlapping events independently. Wait up to one second for a matching response on `audio_status`. A refusal counts as a response. If only B/1 answers, warn once for A/1. Send disarm immediately even while waiting. A late cancel reports the known outcome with `op=cancel`. It cannot turn a finished or uncertain play into an early cancellation.

A missing reply may mean the player already loaded the recording. Never retry automatically. A crash can lose a warning or produce it twice. After an interruption check the player and the original condition before issuing a new event in the current session.

## Evidence and recovery {#sonos-recovery}

A write submits a request. `received` confirms adapter receipt, `accepted` the player reply and `active` an activity event. `done_without_active` means completion without observed activity. Neither `done` nor acceptance proves audibility. `cancel_requested` and `cancel_accepted` do not prove silence. Look for `dismissed`. Equal or lower priorities are busy. Higher priorities must wait for confirmed cessation. Expired, cancelled or superseded requests stay skipped.

If storage is busy, OBS can still cancel an identified clip. An `unknown` result with reason `storage` means cleanup is still unresolved. Wait for the matching outcome and check readiness before sending anything new. If recovery remains required, check the player as described below.

For `not_found`, verify the ID and recording after restore. For `delivery_disabled` check Audio settings. For `capacity` from the Audio resolver, wait for existing links to expire. A sheet capacity warning concerns occupied receipt slots. For errors or unknown delivery, check access from the player's LAN, including firewall and TLS. Browser preview uses a different route. No player download acknowledgement is available. Never paste delivery links into objects or logs.

Pause the sender and close the episode before changing bindings. In **Adapters**, compare the latest result with **Unresolved playback**. A refusal for B/1 can leave A/1 unresolved. Check the indicated player and stop any remaining announcement manually. If the event key is missing, use the player ID, internal number and phase. With catalogue playback and a command binding enabled on the original player, confirm the check as administrator and release the hold. OBS checks the player and clip slot without playback. Refresh after a conflict. Use a fresh session after recovery or restart.

### Upgrade and rollback

Pause senders and take a full backup first. Former fixed URL players become read-only. OBS disables the old integer commands and status bindings. Review their linked objects and sheets in **Adapters**. These disabled links stay local and are omitted from configuration exports. Use new dedicated catalogue bindings and explicitly enable playback. Never reconnect the old sender. For rollback keep writes off and restore the matching application, full backup and sheets together. Recheck the player before enabling writes.
