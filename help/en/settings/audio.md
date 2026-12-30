---
title: Audio
---

# Audio {#settings-audio}

Administrators can reuse a recording in several logic sheets. **Uploading approves the
recording for announcements.** Choose a distinct name, select an MP3 and click **Upload**.
Each file may be up to **30 seconds** and **2 MiB**. The catalogue holds **20 MiB** in
total. OBS checks the stream, including the last frame. A cut exactly between frames
can be indistinguishable from a shorter recording if the file declares no length.

1. Click **Preview** to listen in this browser. Check the entire message before using it.
2. Click **Copy ID** and use that value as the `media_id` for each compatible adapter
   request. Keep URLs and credentials out of sheets. The adapter selects the player.
3. Save a [full database backup](./importexport#settings-importexport-db) after changes.

Names differing only in capitalization, Unicode normalization or spacing count as the same
name. To change the audio, upload under a new name, update references and then delete the old
recording. Deletion breaks references immediately. Reusing a name creates a new ID.

## Backup and recovery

Only a full SQLite backup preserves recordings, IDs and player delivery settings saved in
Admin. Restoring it replaces the catalogue and these settings. Restoring an older snapshot
without a catalogue gives an empty list. A snapshot without Admin settings restores the
startup policy. **Check delivery after restoring** since this can
enable access again. JSON imports, automatic backups, **Back up now** and message archive
restores leave the local catalogue and delivery settings alone.

A factory reset deletes recordings and restores the startup policy. Recover missing IDs
from a full snapshot containing them or upload again and update every affected sheet.
Restart, reset and full restore invalidate player links. Restoring a clip does not play it.

## Player delivery {#settings-audio-delivery}

Open **Settings → Audio → Player delivery**. The badge shows the saved state. Upload and
browser preview work even when delivery is disabled. On a direct LAN you can configure
delivery here without a proxy, file edits or an OBS restart.

1. Check **Allow players to fetch recordings**. Enter the OBS address players can reach,
   for example `http://192.168.10.5:8080`. Include the port and any required path prefix.
   Omit credentials, query parameters and fragments.
2. Enter one player IP or trusted network per line, up to 64 entries. For a network,
   enter its CIDR address, for example `192.168.10.0/24`. A single IP limits access to that
   host. Never allow the entire internet.
3. Check both fields before clicking **Save**. For private IPv4 browser addresses you
   can insert the browser address and an example /24 network. Verify the actual player
   subnet and the route from the player. Browser access alone proves neither.

Changes take effect immediately and invalidate existing links. To stop delivery, clear
the switch and click **Save**. This clears the address and networks in Admin and keeps
delivery off across restarts.

### Startup settings

Admin settings take precedence, including a saved **Disabled** state. **Use startup settings**
removes this override after confirmation. Environment variables (`OBS_AUDIO__BASE_URL` and
`OBS_AUDIO__ALLOWED_NETWORKS`) take precedence over `config.yaml`. Startup delivery defaults
to disabled unless both values are present. Restart OBS only if you change these external
values. For example, the following file settings enable delivery through the proxy below.

```yaml
audio:
  base_url: http://192.168.10.5:8090
  allowed_networks:
    - 192.168.10.0/24
```

### Access with a player link

Use a trusted, isolated LAN. Anyone on an allowed network with a link can fetch that clip
for two minutes after issue, even after deletion. Reads never extend the deadline.
DHCP and shared addresses work. The link cannot verify the physical player. One OBS process
holds up to 256 links and 20 MiB of distinct linked audio. If full, wait for expiry.
Use one process for both issuance and retrieval.

### When a proxy is needed

If the OBS listener is available only on loopback, players need a reachable listener.
Admin settings alone cannot change proxy routing or firewall rules. For example, a
dedicated nginx listener can expose only the download route.
Replace the example addresses. Set `FORWARDED_ALLOW_IPS=127.0.0.1` for OBS, trust only
the proxy and keep its address outside the allowed player networks. Overwrite incoming
forwarding headers. Omit query strings from access logs and any upstream diagnostics.

```nginx
server {
    listen 192.168.10.5:8090;
    access_log off;
    location = /api/audio/clip.mp3 {
        proxy_set_header X-Forwarded-For $remote_addr;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_pass http://127.0.0.1:8080;
    }
    location / { return 404; }
}
```

On a second LAN host, check that the route without a token and the admin API both return
404 on this listener. Have a test adapter request a fresh link and supply it privately to
that host. For example, in Bash use a hidden prompt and pass the URL to curl on standard input.

```bash
read -rs link
printf 'url = "%s"\n' "$link" | curl -fsS -K - -D - -o check.mp3
unset link
cmp original.mp3 check.mp3
```

Expect HTTP 200, `audio/mpeg`, the original length and identical bytes. After two minutes
the same link must return 404. HTTP testing alone cannot establish HTTPS or hardware support.
