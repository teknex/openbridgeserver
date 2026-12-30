---
title: Audio
---

# Audio {#settings-audio}

Als Administrator kannst du eine Aufnahme auf mehreren Logikblättern verwenden.
**Mit dem Hochladen gibst du die Aufnahme für Durchsagen frei.** Gib einen eindeutigen
Namen ein, wähle eine MP3-Datei und klicke auf **Hochladen**. Pro Datei gelten
**30 Sekunden** und **2 MiB**, insgesamt **20 MiB**. OBS prüft den Audiostream bis zum
letzten Frame. Endet eine Datei ohne Längenangabe genau an einer Framegrenze, lässt sich
ein abgeschnittenes Ende unter Umständen nicht erkennen.

1. Klicke auf **Anhören** und prüfe die gesamte Durchsage. Nur dieser Browser spielt sie ab.
2. Klicke auf **ID kopieren** und verwende den Wert als `media_id` für jeden passenden
   Adapteraufruf. URLs und Zugangsdaten gehören nicht aufs Logikblatt. Der Adapter wählt das Gerät.
3. Erstelle nach Änderungen eine [vollständige Datenbanksicherung](./importexport#settings-importexport-db).

Bei Namen ignoriert OBS Unterschiede in Gross- und Kleinschreibung, Unicode-Normalisierung
und Abständen. Lade eine geänderte Aufnahme unter einem neuen Namen hoch, aktualisiere
die Verweise und lösche dann die alte Aufnahme. Beim Löschen werden die Verweise sofort
ungültig. Auch bei gleichem Namen erhält jede neue Aufnahme eine neue ID.

## Sicherung und Wiederherstellung

Nur vollständige SQLite-Sicherungen enthalten Aufnahmen und IDs. Das Einspielen ersetzt
den Katalog. Eine Sicherung aus der Zeit vor dem Katalog ergibt eine leere Liste.
JSON-Import, Autobackup, **Jetzt sichern** und die Wiederherstellung des Meldungsarchivs
lassen lokale Aufnahmen unverändert. Ein Werksreset löscht sie. Stelle fehlende IDs aus
einer vollständigen Sicherung mit diesen Aufnahmen wieder her oder lade die Dateien erneut
hoch und aktualisiere alle betroffenen Logikblätter. Neustart, Werksreset und Wiederherstellung
der Datenbank machen Wiedergabelinks ungültig. Die Wiederherstellung startet keine Wiedergabe.

## Netzwerk für Wiedergabegeräte

Hochladen und Anhören im Browser funktionieren ohne Netzwerkfreigabe. Für die Auslieferung
konfigurierst du beide Optionen in `config.yaml` und startest OBS neu. Verwende eine für
die Geräte erreichbare Adresse, zum Beispiel

```yaml
audio:
  base_url: http://192.168.10.5:8090
  allowed_networks:
    - 192.168.10.0/24
```

Verwende ein vertrauenswürdiges, isoliertes LAN. Wer im erlaubten Netz den Link kennt,
kann die Aufnahme ab Ausgabe zwei Minuten lang abrufen, auch nach dem Löschen.
Abrufe verlängern die Frist nicht. DHCP und gemeinsame IP-Adressen funktionieren.
Der Link prüft die Geräteidentität nicht. Ein OBS-Prozess hält bis zu 256 Links und
20 MiB unterschiedlicher verlinkter Aufnahmen. Warte bei voller Belegung auf den Ablauf.
Ausgabe und Abruf müssen im selben OBS-Prozess erfolgen.

Wenn OBS auf Loopback lauscht, kann ein eigener nginx-Port nur die Audioroute freigeben.
Passe die Adressen an. Setze für OBS `FORWARDED_ALLOW_IPS=127.0.0.1`, vertraue ausschliesslich
dem Proxy und nimm dessen Adresse nicht ins Gerätenetz auf. Überschreibe eingehende
Weiterleitungsheader und halte URL-Parameter aus Zugriffs- und Diagnoseprotokollen heraus.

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

Prüfe von einem zweiten Rechner im LAN aus, dass der Abruf ohne Token und die Admin-API
an diesem Port jeweils 404 liefern. Lass einen Testadapter einen frischen Link anfordern
und übertrage ihn vertraulich. In Bash kannst du den Link verdeckt eingeben und über die
Standardeingabe an curl übergeben.

```bash
read -rs link
printf 'url = "%s"\n' "$link" | curl -fsS -K - -D - -o check.mp3
unset link
cmp original.mp3 check.mp3
```

Erwarte HTTP 200, `audio/mpeg`, die ursprüngliche Länge und identische Bytes. Nach zwei Minuten
muss derselbe Link 404 liefern. HTTPS und echte Geräte erfordern separate Tests.
