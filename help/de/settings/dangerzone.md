---
title: Gefahrenzone
---

# Gefahrenzone

Die Gefahrenzone findest du im Admin-GUI unter **Einstellungen → Gefahrenzone**.

## Unwiderrufliche Löschaktionen {#settings-dangerzone}

Alle Aktionen auf dieser Seite sind **unwiderruflich** und erfordern eine explizite
Bestätigung, bevor sie ausgeführt werden:

- **Alle Verknüpfungen löschen** — löscht alle Verknüpfungen; Objekte und Adapter-Instanzen
  selbst bleiben erhalten.
- **Alle Objekte löschen** — löscht alle Objekte inklusive ihrer Verknüpfungen.
- **Alle Logikblätter löschen** — löscht alle Logikblätter und stoppt die Logik-Engine.
- **Alle Adapter löschen** — stoppt und löscht alle Adapter-Instanzen inklusive ihrer
  Verknüpfungen.
- **KNX-Gruppenadressen löschen** — löscht alle importierten KNX-Gruppenadressen (nur aktiv,
  wenn welche vorhanden sind).
- **Zurücksetzen auf Werkseinstellungen** — löscht alles auf einmal: Objekte, Verknüpfungen,
  Adapter, KNX-Gruppenadressen, Logikblätter, Audioaufnahmen, Icons und den FontAwesome-API-Key.
  **Benutzerkonten bleiben dabei als einzige Ausnahme erhalten.**

Ein Werksreset löscht Aufnahmen, Wiedergabelinks und die im Admin-GUI gespeicherten
Einstellungen für den Geräteabruf. Prüfe danach [Wiedergabegeräte](./audio#settings-audio-delivery),
da die Startkonfiguration den Abruf aktivieren kann. Sichere zuvor die
[gesamte Datenbank](./importexport#settings-importexport-db). JSON und Autobackups enthalten
weder Aufnahmen noch die Einstellungen für den Geräteabruf.
