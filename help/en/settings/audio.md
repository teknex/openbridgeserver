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

Only full SQLite backups preserve audio and IDs. Restoring one replaces the catalogue.
A snapshot from before the catalogue existed restores an empty list. JSON imports, automatic
backups, **Back up now** and message archive restores leave local recordings alone.
A factory reset deletes them. Recover missing IDs from a full snapshot containing them or
upload again and update every affected sheet. Restart, reset and full restore invalidate
player links. Restoring a clip does not play it.

## Player network

Upload and browser preview work without a player network. For delivery, set both options in
`config.yaml` and restart OBS. Use the address reachable by players. For example

```yaml
audio:
  base_url: http://192.168.10.5:8090
  allowed_networks:
    - 192.168.10.0/24
```

Use a trusted, isolated LAN. Anyone on an allowed network with a link can fetch that clip
for two minutes after issue, even after deletion. Reads never extend the deadline.
DHCP and shared addresses work. The link cannot verify the physical player. One OBS process
holds up to 256 links and 20 MiB of distinct linked audio. If full, wait for expiry.
Use one process for both issuance and retrieval.

For OBS on loopback, a dedicated nginx listener can expose only the download route.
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
