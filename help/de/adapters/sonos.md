# Sonos-Durchsagen {#adapter-sonos}

Unter **Adapter** für jeden Player eine **SONOS**-Instanz anlegen. Reservierte IPv4-Adresse und feste UPnP-ID ab `RINCON_` eintragen, ohne `uuid:`. Bei einem Adresswechsel die ID beibehalten. Ein vertrauenswürdiges LAN verwenden. Die ID allein authentifiziert das Gerät nicht. **Verbindung testen** prüft Identität und Zustand. Dabei wird nichts abgespielt. Ob der Player eine Aufnahme abrufen kann, bleibt offen.

OBS fragt den Zustand standardmäßig alle 30 Sekunden ab (5–3600). In der Instanz stehen letzte erfolgreiche Abfrage und letzte Änderung getrennt. Die verknüpften Objekte führen zu Bindungen und Verwendung in der Logik. Sichtbar sind nur freigegebene Objekte und Blätter.

## Betriebsart und Bindungen {#sonos-bindings}

Zum reinen Lesen die Wiedergabe ausgeschaltet lassen. Für Durchsagen **AudioClip aus Katalog** wählen und die Lautstärke begrenzen (Standard 30, maximal 100). Nur eine aktive Instanz darf den Player steuern. Die normale Wiedergabe bleibt gesperrt, weil OBS die manuelle Übernahme einer Quelle nicht zuverlässig erkennt.

Pro Messwert oder Befehl ein Objekt anlegen und in der Bindung Instanz und Funktion auswählen. SOURCE liest, DEST sendet. Befehle und Antworten über eigene Objekte ohne Formel, Zuordnung, Änderungsfilter, Mindestdifferenz oder Drosselung führen. Nur einen autorisierten Sender verwenden. MQTT /set und gespeicherte Anfangswerte lösen keine direkten Befehle aus.

| Funktion | Richtung und Typ | Bedeutung |
| --- | --- | --- |
| `available` | SOURCE BOOLEAN | Identität und Zustand erfolgreich geprüft |
| `transport` | SOURCE STRING | Wiedergabestatus |
| `volume` | SOURCE INTEGER | Grundlautstärke 0–100 |
| `mute` | SOURCE BOOLEAN | Stummschaltung |
| `group_members` | SOURCE STRING | Sortierte Player-IDs |
| `audio_clip` | SOURCE STRING | supported, unsupported oder unknown |
| `audio_request`, `audio_cancel` | DEST STRING | Vollständiger Katalogauftrag oder Abbruch als JSON |
| `audio_ready`, `audio_status` | SOURCE STRING | Sitzung und Bereitschaft bzw. Ergebnis je Ereignis |

Bei fehlgeschlagener Abfrage wird die Verfügbarkeit falsch, die Qualität anderer Werte schlecht und die AudioClip-Unterstützung unbekannt mit unsicherer Qualität. Fällt nur deren Prüfung aus, bleiben die anderen Messwerte nutzbar. Bei fehlenden Messwerten SoCo prüfen, bei fehlender Wiedergabe den vorgesehenen WebSocket-Client. Einzelbetrieb, Stummschaltung, ausdrückliche AudioClip-Unterstützung und vollständige Haushalts-ID prüfen. OBS ändert weder Gruppen noch Stummschaltung und wechselt nie selbst die Betriebsart.

## Zwei Tastendrücke und eine fehlende Antwort {#sonos-example}

Unter [Einstellungen → Audio](../settings/audio#settings-audio) eine MP3-Datei hochladen und die ID kopieren. Dieselbe Aufnahme kann mit je einem Auftrag an mehrere Player gehen. Der Sender legt den vollständigen Auftrag beim Auslösen fest. Für Studio die aktuelle Sitzung aus `audio_ready` übernehmen, eine neue Folge wählen und `start_by` auf den Auslösezeitpunkt plus zwei Sekunden in UTC setzen (bei Vorrang bis zu fünf). Alle Beispielwerte ersetzen.

```json
{"v":1,"session":"0123456789abcdef0123456789abcdef","episode":"A","order":1,"start_by":"2027-01-15T12:00:05Z","priority":10,"media_id":"clip_7f210123456789abcdef0123456789ab","volume":24}
```

Ein eigenes internes STRING-Objekt ohne externe Schreibfreigabe verwenden. **Objekt lesen** mit **Objekt schreiben** auf `audio_request` verbinden, **Wert → Wert** und **Geändert → Trigger**. Beide Änderungsfilter ausschalten. Nur geprüfte vollständige Aufträge eines vertrauenswürdigen Senders zuführen. Der Geändert-Impuls belegt weder Qualität noch Aktualität. Bei Zeitablauf, Speichern oder Wiederverbindung keine neue Frist erzeugen.

Nach Abschluss erneut mit Nummer 2 und eigener Frist auslösen. Bei erneuter Zustellung die ursprünglichen Daten beibehalten. Zum Abbruch von 2 folgenden Text an `audio_cancel` senden. Zum Schließen von A `op` auf `close` setzen und `order` entfernen. Ein früher Abbruch sperrt nur diese Nummer, Schließen dagegen alle späteren Aufträge in A. B beginnt mit 1. Nach 15 Sekunden Ruhe eine neue Folge verwenden. Auch bei voller Sitzung muss eine Wiederholung vor Ablauf der Ruhefrist starten. OBS prüft die Höchstfrist von fünf Sekunden beim Eingang. Wartezeit auf die Datenbank zählt zur ursprünglichen Startfrist.

```json
{"v":1,"session":"0123456789abcdef0123456789abcdef","episode":"A","order":2,"op":"cancel"}
```

Wird A/2 vor der Zustellung abgebrochen, bleiben A/1 und A/3 auch bei zweifacher Zustellung von A/2 möglich. Hat A/3 eine frühere Warnung überholt, bleibt diese gesperrt.

Bei `session_full` beendet OBS noch laufende Aufträge. Abbruch und Schließen sind mit der ursprünglichen Sitzung weiter möglich. Die neue Sitzung aus `audio_ready` nur für neue Auslöser verwenden. Bei `occupied` prüfen, was bereits läuft. OBS lässt fremde Wiedergaben unangetastet.

### Jede Rückmeldung prüfen

Vor dem Senden Player, Sitzung, Folge, Nummer und Vorgang festhalten. Überlappende Aufträge getrennt verfolgen. Eine Sekunde auf eine passende Antwort über `audio_status` warten. Auch eine Ablehnung zählt. Antwortet nur B/1, einmal vor der fehlenden Antwort für A/1 warnen. Einen Abbruch auch bei offenen Antworten sofort senden. Bei spätem Abbruch meldet `op=cancel` das bekannte Ergebnis. Eine abgeschlossene oder ungeklärte Wiedergabe gilt dadurch nicht als vorzeitig verhindert.

Ohne Antwort kann der Player die Aufnahme bereits geladen haben. Nie automatisch wiederholen. Nach einem Absturz kann eine Warnung fehlen oder doppelt erscheinen. Nach einer Unterbrechung Player und Auslösebedingung prüfen, bevor ein neues Ereignis in der aktuellen Sitzung ausgelöst wird.

## Auswertung und Wiederherstellung {#sonos-recovery}

Schreiben übergibt den Auftrag. `received` bestätigt den Eingang beim Adapter, `accepted` die Player-Antwort und `active` eine Aktivitätsmeldung. `done_without_active` bedeutet Abschluss ohne beobachtete Aktivität. Weder `done` noch eine Annahme beweist Hörbarkeit. Nach `cancel_requested` oder `cancel_accepted` auf `dismissed` achten. Gleiche oder niedrigere Prioritäten erhalten busy. Höhere warten auf das bestätigte Ende. Abgelaufene, abgebrochene oder überholte Aufträge bleiben gesperrt.

Auch bei belegter Datenbank kann OBS einen eindeutig zugeordneten Clip abbrechen. Bei `unknown` mit Grund `storage` ist der Abbruch noch ungeklärt. Vor einem neuen Auftrag das passende Ergebnis abwarten und die Bereitschaft prüfen. Bleibt die Wiederherstellung erforderlich, den Player wie unten beschrieben prüfen.

Bei `not_found` nach einer Wiederherstellung ID und Aufnahme prüfen. Bei `delivery_disabled` die Audio-Einstellungen kontrollieren. Bei `capacity` aus der Audio-Auflösung den Ablauf bestehender Links abwarten. Eine Kapazitätswarnung aus dem Blatt betrifft belegte Warteplätze. Bei Fehlern oder unklarem Abruf den Zugriff aus dem Player-Netz einschließlich Firewall und TLS prüfen. Die Browser-Vorschau nutzt einen anderen Zugang. Eine Downloadbestätigung des Players fehlt. Auslieferungslinks nie in Objekte oder Protokolle kopieren.

Vor Änderungen der Bindungen den Sender anhalten und die Folge schließen. Unter **Adapter** das letzte Ergebnis mit **Ungeklärte Wiedergabe** vergleichen. Trotz Ablehnung von B/1 kann A/1 noch offen sein. Den angezeigten Player prüfen und eine laufende Durchsage manuell stoppen. Fehlt der Ereignisschlüssel, helfen Player-ID, interne Nummer und Phase. Am ursprünglichen Player die Katalogwiedergabe und eine Befehlsbindung aktivieren. Als Administrator die Prüfung bestätigen und die Sperre aufheben. OBS prüft Player und Clip-Belegung ohne Wiedergabe. Bei Konflikten neu laden. Nach Freigabe oder Neustart eine neue Sitzung verwenden.

### Upgrade und Rückkehr zur alten Version

Zuerst Sender anhalten und eine Vollsicherung erstellen. Player mit fester URL wechseln zum reinen Lesen. OBS deaktiviert die alten Ganzzahlbefehle und Statusbindungen. Unter **Adapter** die verknüpften Objekte und Blätter prüfen. Die deaktivierten Verknüpfungen bleiben lokal und fehlen im Konfigurationsexport. Eigene Katalogbindungen anlegen und die Wiedergabe ausdrücklich einschalten. Den alten Sender nicht wieder anschließen. Zur Rückkehr bei gesperrten Schreibzugriffen passende Anwendung, Vollsicherung und Blätter zusammen wiederherstellen. Vor der Freigabe den Player erneut prüfen.
