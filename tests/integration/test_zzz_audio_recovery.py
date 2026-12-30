"""Use the destructive-test end of the suite for actual restore and reset."""

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from obs import audio, config
from obs.admin_cli import create_backup
from obs.api.v1 import autobackup, icons
from obs.audio.delivery import DELIVERY_KEY
from obs.logic.manager import get_logic_manager

pytestmark = pytest.mark.integration


async def test_audio_recovery(client, auth_headers, tmp_path, monkeypatch):
    settings = config.get_settings()
    # Full restore reloads all persisted settings into the session-scoped manager.
    manager = get_logic_manager()
    monkeypatch.setattr(manager, "_app_config", manager._app_config.copy())
    monkeypatch.setattr(settings, "audio", config.AudioSettings(base_url="http://testserver", allowed_networks=["127.0.0.1"]))
    monkeypatch.setattr(autobackup, "_autobackup_dir", lambda: tmp_path)
    monkeypatch.setattr(icons, "_icons_dir", lambda: tmp_path)

    async def request(method, path, **kwargs):
        result = await client.request(method, "/api/v1/" + path, headers=auth_headers, **kwargs)
        assert result.is_success, result.text
        return result

    async def items():
        return (await request("GET", "audio")).json()["items"]

    # Other integration cases deliberately leave malformed configuration in
    # the shared DB. Begin the destructive recovery checks with a clean slate.
    await request("DELETE", "config/reset")
    original = (await request("GET", "config/export/db")).content
    startup = (await request("GET", "audio/delivery")).json()
    assert startup["source"] == "startup"
    delivery = {"enabled": True, "base_url": "http://players:8090", "allowed_networks": ["127.0.0.0/24"]}
    saved = (await request("PUT", "audio/delivery", json=delivery)).json()
    assert saved["source"] == "admin"
    old = tmp_path / "old.sqlite"
    old.write_bytes(original)
    with closing(sqlite3.connect(old)) as conn:
        conn.execute("DROP TABLE audio_clips")
        conn.execute("DROP TABLE sonos_effects")
        conn.execute("DROP TABLE sonos_state")
        conn.execute("DELETE FROM schema_version WHERE version>=61")
        conn.commit()
    recordings = {}
    for index in range(9):
        data = (b"\xff\xfb\x94\xc0" + bytes(380)) * (index + 10)
        clip = (await request("POST", "audio", files={"file": ("bell.mp3", data)}, data={"name": f"Bell {index}"})).json()
        recordings[clip["media_id"]] = data
    before = await items()
    media_id = next(iter(recordings))
    link = await audio.resolve(media_id, "first")
    token = link.url.split("=")[1]
    exported = await request("GET", "config/export")
    name = (await request("POST", "config/autobackup/run")).json()["name"]
    for content in (exported.text, (tmp_path / f"{name}.json").read_text()):
        assert media_id not in content and token not in content and DELIVERY_KEY not in content
    archive = await request("GET", "message-archives/export/db")
    await request("POST", "message-archives/import/db", files={"file": ("archive.sqlite", archive.content)})
    assert await items() == before
    assert (await request("GET", "audio/delivery")).json() == saved
    gui = (await request("GET", "config/export/db")).content
    cli = create_backup(Path(settings.database.path), str(tmp_path / "cli.sqlite")).read_bytes()
    for snapshot in (gui, cli):
        assert token.encode() not in snapshot
        for empty in (False, True):
            if empty:
                link = await audio.resolve(media_id, "first")
                await request("DELETE", "config/reset")
                assert (await client.get(link.url)).status_code == 404
            imported = exported.json()
            imported["app_settings"].append({"key": DELIVERY_KEY, "value": "invalid"})
            await request("POST", "config/import", json=imported)
            await request("POST", "config/autobackup/restore/" + name)
            assert await items() == ([] if empty else before)
            assert (await request("GET", "audio/delivery")).json() == (startup if empty else saved)
        with pytest.raises(audio.ResolutionError, match="not_found"):
            await audio.resolve(media_id, "missing")
        await request("POST", "config/import/db", files={"file": ("obs.sqlite", snapshot)})
        assert await items() == before
        assert not audio._grants
        assert (await request("GET", "audio/delivery")).json() == saved
        for key, data in recordings.items():
            link = await audio.resolve(key, "restored")
            assert link.url.startswith(delivery["base_url"] + audio.PLAYER_PATH)
            assert (await client.get(link.url)).content == data
    await request("POST", "config/import/db", files={"file": ("old.sqlite", old.read_bytes())})
    assert not await items()
    assert (await request("GET", "audio/delivery")).json() == startup
    assert (await client.get(link.url)).status_code == 404
    with pytest.raises(audio.ResolutionError, match="not_found"):
        await audio.resolve(media_id, "missing")


async def test_reset_reports_audio_failure(client, auth_headers, monkeypatch):
    from obs.db.database import get_db

    db = get_db()
    execute = db.execute

    async def fail_delete(sql, *args, **kwargs):
        if sql == "DELETE FROM audio_clips":
            raise sqlite3.OperationalError("simulated failure")
        return await execute(sql, *args, **kwargs)

    monkeypatch.setattr(db, "execute", fail_delete)
    result = await client.delete("/api/v1/config/reset", headers=auth_headers)
    assert "Audio reset failed: simulated failure" in result.json()["errors"]
