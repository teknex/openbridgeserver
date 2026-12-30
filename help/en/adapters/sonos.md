# Sonos announcements {#adapter-sonos}

Add a **SONOS** instance for each player under **Adapters**. Enter its reserved IPv4 address and the stable UPnP ID starting with `RINCON_` (omit `uuid:`). Keep the ID when the address changes. Use a trusted LAN. A matching ID cannot authenticate the device. **Test connection** reads identity and state. It never plays audio or proves that a recording is reachable.

Polling defaults to 30 seconds (5–3600). Admin shows the most recent successful check separately from the last state change. Open a linked object to inspect its bindings and Logic usage. You only see objects and sheets you may read.

## Choose one mode {#sonos-bindings}

Start with catalogue playback off and fixed clips unchecked. Leave both off for read-only use. For a fixed clip, enter a trusted, credential-free URL and level 1–100 and enable the fixed clip only. For different announcements, select **Catalogue AudioClip**, leave fixed clips off and set a ceiling (default 30, maximum 100). Only one enabled writer may control a player. Ordinary playback could stop music and replace its source. It remains disabled because source ownership cannot be verified reliably.

Create one object per metric. Select the instance and metric in the binding form. SOURCE means read from Sonos, DEST means send to Sonos. Leave formula, mapping, change filters, delta and throttle off for commands and replies. Use dedicated objects and a single authorised sender. MQTT /set and cached seeds cannot send commands.

| Metric | Direction and type | Meaning |
| --- | --- | --- |
| `available` | SOURCE BOOLEAN | Last identity and state check succeeded |
| `transport` | SOURCE STRING | Playback state |
| `volume` | SOURCE INTEGER | Base level 0–100 |
| `mute` | SOURCE BOOLEAN | Muted |
| `group_members` | SOURCE STRING | Sorted player IDs |
| `audio_clip` | SOURCE STRING | supported, unsupported or unknown |
| `clip_play`, `clip_cancel` | DEST INTEGER | Fixed clip, positive increasing play number or exact cancellation number below 2⁵³ |
| `clip_status` | SOURCE STRING | Fixed clip number and phase |
| `audio_request`, `audio_cancel` | DEST STRING | One catalogue request or cancellation as JSON |
| `audio_ready`, `audio_status` | SOURCE STRING | Session and readiness, or event result |

A failed state check makes availability false, other readings bad and capability unknown with uncertain quality. A failed capability check alone leaves readings usable. Check SoCo for missing state and the pinned WebSocket client for missing playback. Verify solo membership, mute, explicit AudioClip support and the full household ID. OBS never regroups, unmutes or switches modes.

## Two presses and a missing result {#sonos-example}

Upload an MP3 in [Settings → Audio](../settings/audio#settings-audio). Copy its ID. Use the same recording on several players with a separate request for each. The sender must freeze the complete request at the live trigger. For Studio, copy the current session from `audio_ready`, choose a fresh episode and set `start_by` to trigger time plus 2 seconds UTC (up to 5 for takeover). Replace all sample values.

```json
{"v":1,"session":"0123456789abcdef0123456789abcdef","episode":"A","order":1,"start_by":"2027-01-15T12:00:05Z","priority":10,"media_id":"clip_7f210123456789abcdef0123456789ab","volume":24}
```

Use a dedicated internal STRING input, external writes off. Wire Read Object **value → value** and **changed → trigger** to Write Object on `audio_request`. Disable both change filters. Only feed already validated, complete requests from a trusted live sender. The changed pulse alone cannot establish quality or freshness. Never regenerate a deadline on a timer, save or reconnect.

After completion press again with order 2 and its own deadline. Redelivery repeats the original bytes. To cancel 2, send the following to `audio_cancel`. To close A change `op` to `close` and remove `order`. An early cancellation protects only that order. Close blocks all later A requests. Start B with order 1. After 15 seconds idle use a fresh episode.

```json
{"v":1,"session":"0123456789abcdef0123456789abcdef","episode":"A","order":2,"op":"cancel"}
```

For a two-press sheet monitor, read the sender input and `audio_status` with separate Read Objects. Feed each value to a JSON Extractor with path `.`. Use two Countdowns with a constant 1 on seconds, restart policy **ignore**, persistence off. For each slot N (1, 2), wire a Python Script result to Start. Connect the extracted request and sender changed pulse to inputs 1 and 2. Replace N with the slot number.

```python
x = inputs["in1"]
result = bool(inputs["in2"] and x and x["order"] == N)
```

For Stop, connect the extracted request, extracted reply and reply changed pulse to inputs 1–3. Use a separate script per slot.

```python
x = inputs["in1"]
y = inputs["in2"]
result = bool(inputs["in3"] and x and y and y["op"] == "play" and y["order"] == N and y["session"] == x["session"] and y["episode"] == x["episode"])
```

Wire each finished pulse to trigger a Write Object with constant text **Studio A/1** or **Studio A/2**. Keep one episode until both waits finish. A missing receipt raises one warning even if the second succeeds. Never retry automatically. Check the last result after restart, which clears these waits.

## Evidence and recovery {#sonos-recovery}

A write submits a request. `received` confirms adapter receipt, `accepted` the player reply and `active` an activity event. `done_without_active` means completion without observed activity. Neither `done` nor acceptance proves audibility. `cancel_requested` and `cancel_accepted` do not prove silence. Look for `dismissed`. Equal or lower priorities are busy. Higher priorities must wait for confirmed cessation. Expired, cancelled or superseded requests stay skipped.

For `not_found`, verify the ID and recording after restore. For `delivery_disabled` check Audio settings. For `capacity` wait for existing links to expire. For errors or unknown delivery, check access from the player's LAN, including firewall and TLS. Browser preview uses a different route. No player download acknowledgement is available. Never paste delivery links into objects or logs.

Before disabling or changing bindings, stop the sender and close the episode. On lost replies, shutdown or a pending effect, inspect the player and manually stop remaining audio. Verify identity and state, then use the administrator recovery action on the instance. It rechecks the player and releases stale ownership without playback. Refresh after a conflict. Restart invalidates the session and never repeats a command.

After an upgrade or uncertain database restore, verify the **highest number ever issued** in the fixed sender’s own records, including early cancels. Stop the sender and drain pending writes first. If OBS retained 40 but the sender issued 42, confirm 42, then resume with 43. With no trustworthy history, retire the old command objects and sender and create a new isolated instance with blank objects. Never attach old topics. Treat raw database copies as uncertain. For rollback inhibit writes and restore the matching application, full backup and sheets together. Check player state again before enabling writes.
