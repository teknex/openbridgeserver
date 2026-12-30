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

### Track overlapping receipts

Use a separate sheet per player. A trusted source assigns a fresh episode token on Start and a strictly increasing serial to every deliberate input, including cancel and close. Preserve the serial, session, original UTC time and content on redelivery. The example uses a single ordered source whose serial survives restarts. Two identical button values alone cannot distinguish a new press from a duplicate.

The tested sheet in `tests/sonos_sheet.py` uses the following wiring **instead of the direct write above**. Never connect both paths.

1. Read the internal trigger, `audio_ready` and `audio_status` separately. Feed each value to a JSON Extractor with path `.`. Only the trigger's **changed** pulse may issue work. A Python Script checks the session and uses Memory to ignore previously consumed serials. Start assigns order 1. A repeat advances the order in the same episode. The latest permitted start is two seconds after the original press. A new session requires a new Start.
2. Keep two receipt slots for play and two for cancel or close. Reserve a play slot before writing to `audio_request`. When both play slots are busy, report `capacity` with the key and skip the play.
3. Wire the validated control pulse directly to `audio_cancel`. Send it once even when all slots are busy. Track the reply separately. A new input for a pending control key shares its original deadline. If a different key has no free control slot, report `receipt_untracked` with the key immediately. Check the player and pending cleanup. The command went out but the sheet cannot monitor its receipt.
4. Use a Countdown and two Memory blocks per slot. One holds the key, the other tracks **running**. Store player ID, session, episode, order and operation together. Use a null order for a close in the stored key only.
5. Wire the reservation pulse to **Start**, set **seconds** to 1 and select **ignore** for repeated starts. Keep persistence enabled for all three blocks and **resume** on server restart. Wire **Stop** to a fresh status matching the stored key and a phase valid for that operation. A refusal is a receipt. An acceptance for B/1 cannot release A/1.
6. Wire **finished** to a warning using that slot's stored key. Reset both Memory blocks on **finished** or **aborted**. If the timer survives an edit but its key is lost, report the player and slot as `interrupted`. Report each missing receipt once. A missing reply can also mean a lost acknowledgement after a load. Never resend automatically.

A compatible save and a clean restart preserve outstanding waits. An overdue wait warns on recovery. Warning delivery may follow the one-second deadline. After a crash or loss of sheet state, check the adapter's last result and pending cleanup before starting again. This example assumes validated inputs and does not establish the freshness of a raw device signal.

## Evidence and recovery {#sonos-recovery}

A write submits a request. `received` confirms adapter receipt, `accepted` the player reply and `active` an activity event. `done_without_active` means completion without observed activity. Neither `done` nor acceptance proves audibility. `cancel_requested` and `cancel_accepted` do not prove silence. Look for `dismissed`. Equal or lower priorities are busy. Higher priorities must wait for confirmed cessation. Expired, cancelled or superseded requests stay skipped.

For `not_found`, verify the ID and recording after restore. For `delivery_disabled` check Audio settings. For `capacity` from the Audio resolver, wait for existing links to expire. A sheet capacity warning concerns occupied receipt slots. For errors or unknown delivery, check access from the player's LAN, including firewall and TLS. Browser preview uses a different route. No player download acknowledgement is available. Never paste delivery links into objects or logs.

Before disabling or changing bindings, stop the sender and close the episode. On lost replies, shutdown or a pending effect, inspect the player and manually stop remaining audio. Verify identity and state, then use the administrator recovery action on the instance. It rechecks the player and releases stale ownership without playback. Refresh after a conflict. Restart invalidates the session and never repeats a command.

After an upgrade or uncertain database restore, verify the **highest number ever issued** in the fixed sender’s own records, including early cancels. Stop the sender and drain pending writes first. If OBS retained 40 but the sender issued 42, confirm 42, then resume with 43. With no trustworthy history, retire the old command objects and sender and create a new isolated instance with blank objects. Never attach old topics. Treat raw database copies as uncertain. For rollback inhibit writes and restore the matching application, full backup and sheets together. Check player state again before enabling writes.
