# Sonos-Durchsagen {#adapter-sonos}

Unter **Adapter** für jeden Player eine **SONOS**-Instanz anlegen. Reservierte IPv4-Adresse und feste UPnP-ID ab `RINCON_` eintragen, ohne `uuid:`. Bei einem Adresswechsel die ID beibehalten. Ein vertrauenswürdiges LAN verwenden. Die ID allein authentifiziert das Gerät nicht. **Verbindung testen** prüft Identität und Zustand. Dabei wird nichts abgespielt. Ob der Player eine Aufnahme abrufen kann, bleibt offen.

OBS fragt den Zustand standardmäßig alle 30 Sekunden ab (5–3600). In der Instanz stehen letzte erfolgreiche Abfrage und letzte Änderung getrennt. Die verknüpften Objekte führen zu Bindungen und Verwendung in der Logik. Sichtbar sind nur freigegebene Objekte und Blätter.

## Betriebsart und Bindungen {#sonos-bindings}

Zum reinen Lesen den Katalog ausgeschaltet und den festen Clip deaktiviert lassen. Für einen festen Clip eine vertrauenswürdige URL ohne Zugangsdaten und Lautstärke 1–100 eintragen und nur den festen Clip einschalten. Für wechselnde Durchsagen **AudioClip aus Katalog** wählen, den festen Clip deaktivieren und die Obergrenze setzen (Standard 30, maximal 100). Nur eine aktive Instanz darf den Player steuern. Die normale Wiedergabe könnte Musik stoppen und die Quelle ersetzen. Sie bleibt gesperrt, weil eine manuelle Übernahme nicht zuverlässig erkennbar ist.

Pro Messwert oder Befehl ein Objekt anlegen und in der Bindung Instanz und Funktion auswählen. SOURCE liest, DEST sendet. Befehle und Antworten über eigene Objekte ohne Formel, Zuordnung, Änderungsfilter, Mindestdifferenz oder Drosselung führen. Nur einen autorisierten Sender verwenden. MQTT /set und gespeicherte Anfangswerte lösen keine direkten Befehle aus.

| Funktion | Richtung und Typ | Bedeutung |
| --- | --- | --- |
| `available` | SOURCE BOOLEAN | Identität und Zustand erfolgreich geprüft |
| `transport` | SOURCE STRING | Wiedergabestatus |
| `volume` | SOURCE INTEGER | Grundlautstärke 0–100 |
| `mute` | SOURCE BOOLEAN | Stummschaltung |
| `group_members` | SOURCE STRING | Sortierte Player-IDs |
| `audio_clip` | SOURCE STRING | supported, unsupported oder unknown |
| `clip_play`, `clip_cancel` | DEST INTEGER | Fester Clip, positive steigende Nummer unter 2⁵³ oder exakte Nummer zum Abbrechen |
| `clip_status` | SOURCE STRING | Nummer und Phase des festen Clips |
| `audio_request`, `audio_cancel` | DEST STRING | Vollständiger Katalogauftrag oder Abbruch als JSON |
| `audio_ready`, `audio_status` | SOURCE STRING | Sitzung und Bereitschaft bzw. Ergebnis je Ereignis |

Bei fehlgeschlagener Abfrage wird die Verfügbarkeit falsch, die Qualität anderer Werte schlecht und die AudioClip-Unterstützung unbekannt mit unsicherer Qualität. Fällt nur deren Prüfung aus, bleiben die anderen Messwerte nutzbar. Bei fehlenden Messwerten SoCo prüfen, bei fehlender Wiedergabe den vorgesehenen WebSocket-Client. Einzelbetrieb, Stummschaltung, ausdrückliche AudioClip-Unterstützung und vollständige Haushalts-ID prüfen. OBS ändert weder Gruppen noch Stummschaltung und wechselt nie selbst die Betriebsart.

## Zwei Tastendrücke und eine fehlende Antwort {#sonos-example}

Unter [Einstellungen → Audio](../settings/audio#settings-audio) eine MP3-Datei hochladen und die ID kopieren. Dieselbe Aufnahme kann mit je einem Auftrag an mehrere Player gehen. Der Sender legt den vollständigen Auftrag beim Auslösen fest. Für Studio die aktuelle Sitzung aus `audio_ready` übernehmen, eine neue Folge wählen und `start_by` auf den Auslösezeitpunkt plus zwei Sekunden in UTC setzen (bei Vorrang bis zu fünf). Alle Beispielwerte ersetzen.

```json
{"v":1,"session":"0123456789abcdef0123456789abcdef","episode":"A","order":1,"start_by":"2027-01-15T12:00:05Z","priority":10,"media_id":"clip_7f210123456789abcdef0123456789ab","volume":24}
```

Ein eigenes internes STRING-Objekt ohne externe Schreibfreigabe verwenden. **Objekt lesen** mit **Objekt schreiben** auf `audio_request` verbinden, **Wert → Wert** und **Geändert → Trigger**. Beide Änderungsfilter ausschalten. Nur geprüfte vollständige Aufträge eines vertrauenswürdigen Senders zuführen. Der Geändert-Impuls belegt weder Qualität noch Aktualität. Bei Zeitablauf, Speichern oder Wiederverbindung keine neue Frist erzeugen.

Nach Abschluss erneut mit Nummer 2 und eigener Frist auslösen. Bei erneuter Zustellung die ursprünglichen Daten beibehalten. Zum Abbruch von 2 folgenden Text an `audio_cancel` senden. Zum Schließen von A `op` auf `close` setzen und `order` entfernen. Ein früher Abbruch sperrt nur diese Nummer, Schließen dagegen alle späteren Aufträge in A. B beginnt mit 1. Nach 15 Sekunden Ruhe eine neue Folge verwenden.

```json
{"v":1,"session":"0123456789abcdef0123456789abcdef","episode":"A","order":2,"op":"cancel"}
```

### Überlappende Rückmeldungen überwachen

Je Player ein eigenes Blatt verwenden. Eine vertrauenswürdige Quelle vergibt bei Start eine neue Folgenkennung und bei jeder bewussten Eingabe eine fortlaufende Nummer, auch für Abbruch und Schließen. Bei erneuter Zustellung bleiben Nummer, Sitzung, ursprüngliche UTC-Zeit und Inhalt unverändert. Das Beispiel setzt eine einzige Quelle mit geordneter Zustellung und neustartfester Nummerierung voraus. Zwei gleiche Tasterwerte allein lassen keinen Rückschluss auf eine erneute Betätigung zu.

Das getestete Blatt in `tests/sonos_sheet.py` verwendet die folgende Schaltung **anstelle der direkten Verbindung oben**. Nie beide Schreibwege anschließen.

1. Internen Auslöser, `audio_ready` und `audio_status` getrennt lesen. Jeden Wert an einen JSON-Extraktor mit Pfad `.` anschließen. Nur der **Geändert**-Impuls des Auslösers darf einen Auftrag erzeugen. Ein Python-Skript prüft die Sitzung und erkennt mit einem Speicher bereits verbrauchte Eingaben. Start vergibt innerhalb der Folge die Auftragsnummer 1. Jede weitere Betätigung erhöht sie. Die Startfrist endet zwei Sekunden nach der ursprünglichen Betätigung. Nach einem Sitzungswechsel ist ein neuer Start erforderlich.
2. Zwei Warteplätze für die Wiedergabe und zwei weitere für Abbruch und Schließen vorsehen. Vor dem Schreiben auf `audio_request` einen Wiedergabeplatz reservieren. Sind beide belegt, `capacity` mit Schlüssel melden und die Wiedergabe auslassen.
3. Den geprüften Steuerimpuls direkt mit `audio_cancel` verbinden. Auch bei voller Belegung einmal senden. Die Antwort getrennt überwachen. Bei einer erneuten Betätigung mit demselben offenen Befehlsschlüssel bleibt die ursprüngliche Frist bestehen. Fehlt für einen anderen Schlüssel ein freier Steuerplatz, sofort `receipt_untracked` mit Schlüssel melden. Player und ausstehende Bereinigung prüfen. Das Blatt hat den Befehl ausgegeben, kann aber den Eingang beim Adapter nicht überwachen.
4. Je Platz einen Countdown und zwei Speicher verwenden. Einer hält den Schlüssel, der andere merkt sich den Ausgang **Läuft**. Player-ID, Sitzung, Folge, Auftragsnummer und Vorgang zusammen speichern. Beim Schließen nur im gespeicherten Schlüssel die Auftragsnummer auf `null` setzen.
5. Reservierungsimpuls mit **Start** verbinden, **Sekunden** auf 1 setzen und für erneuten Start **ignore** wählen. Speicherung bei allen drei Bausteinen aktiviert lassen und beim Serverneustart **resume** verwenden. **Stopp** nur bei einer neuen Rückmeldung mit passendem Schlüssel und gültiger Phase für den Vorgang auslösen. Auch eine Ablehnung bestätigt den Eingang. Eine Annahme für B/1 gibt den Platz von A/1 nicht frei.
6. Beim **Ablauf** mit dem gespeicherten Schlüssel des Platzes warnen. Bei **Ablauf** oder **Abbruch** beide Speicher zurücksetzen. Bleibt bei einer Änderung nur der Timer erhalten, den Player und Platz mit `interrupted` melden. Jede fehlende Antwort einmal melden. Auch nach erfolgreichem Laden kann die Rückmeldung verloren gehen. Nie automatisch erneut senden.

Kompatibles Speichern und ein geordneter Neustart erhalten offene Wartezeiten. Bei überschrittener Frist erfolgt die Warnung beim Wiederanlauf. Die Zustellung kann nach der Ein-Sekunden-Frist erfolgen. Nach Absturz oder Verlust des Blattzustands vor dem nächsten Start das letzte Adapterergebnis und ausstehende Bereinigungen prüfen. Das Beispiel setzt geprüfte Eingaben voraus. Die Aktualität eines rohen Gerätesignals bleibt ungeklärt.

## Auswertung und Wiederherstellung {#sonos-recovery}

Schreiben übergibt den Auftrag. `received` bestätigt den Eingang beim Adapter, `accepted` die Player-Antwort und `active` eine Aktivitätsmeldung. `done_without_active` bedeutet Abschluss ohne beobachtete Aktivität. Weder `done` noch eine Annahme beweist Hörbarkeit. Nach `cancel_requested` oder `cancel_accepted` auf `dismissed` achten. Gleiche oder niedrigere Prioritäten erhalten busy. Höhere warten auf das bestätigte Ende. Abgelaufene, abgebrochene oder überholte Aufträge bleiben gesperrt.

Bei `not_found` nach einer Wiederherstellung ID und Aufnahme prüfen. Bei `delivery_disabled` die Audio-Einstellungen kontrollieren. Bei `capacity` aus der Audio-Auflösung den Ablauf bestehender Links abwarten. Eine Kapazitätswarnung aus dem Blatt betrifft belegte Warteplätze. Bei Fehlern oder unklarem Abruf den Zugriff aus dem Player-Netz einschließlich Firewall und TLS prüfen. Die Browser-Vorschau nutzt einen anderen Zugang. Eine Downloadbestätigung des Players fehlt. Auslieferungslinks nie in Objekte oder Protokolle kopieren.

Vor Deaktivierung oder Änderung der Bindungen Sender anhalten und Folge schließen. Bei verlorener Antwort, Abschaltung oder unklarer Wirkung den Player prüfen und verbleibenden Ton manuell stoppen. Nach Prüfung von ID und Zustand als Administrator die Sperre in der Instanz aufheben. OBS prüft erneut und gibt die Steuerung ohne Wiedergabe frei. Bei Konflikten neu laden. Ein Neustart entwertet die Sitzung und wiederholt keinen Auftrag.

Nach Upgrade oder unsicherer Datenbankwiederherstellung zuerst den Sender stoppen und ausstehende Befehle abarbeiten. Die **höchste jemals vergebene Nummer** einschließlich früher Abbrüche im eigenen Verlauf des Senders prüfen. Kennt OBS 40 und der Sender 42, dann 42 bestätigen und mit 43 fortfahren. Ohne verlässlichen Verlauf alte Befehlsobjekte und Sender stilllegen und eine isolierte Instanz mit neuen leeren Objekten einrichten. Keine alten Topics verbinden. Rohe Datenbankkopien als unsicher behandeln. Beim Zurücksetzen Schreibzugriffe sperren, passende Anwendung, Vollsicherung und Blätter gemeinsam wiederherstellen und den Player vor der Freigabe prüfen.
