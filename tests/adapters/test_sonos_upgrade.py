"""Upgrade and matching backup rollback with writes inhibited."""

import json
import sqlite3
import uuid
from contextlib import closing

import aiosqlite
import pytest

from obs.adapters.sonos.adapter import SonosConfig
from obs.adapters.sonos.configuration import diagnostics
from obs.db import database
from obs.db.backup import copy_for_backup, restore_copy
from tests.sonos_player import CONFIG, PLAYER


@pytest.mark.parametrize("version", [60, 61, 62])
async def test_retire_fixed_instances_without_converting_commands(tmp_path, monkeypatch, version):
    path = tmp_path / "obs.db"
    db = database.Database(str(path))
    with monkeypatch.context() as patch:
        patch.setattr(database, "MIGRATIONS", [m for m in database.MIGRATIONS if m[0] <= version])
        await db.connect()
        await db.disconnect()
    owner = str(uuid.uuid4())
    native = str(uuid.uuid4())
    reader = str(uuid.uuid4())
    settings = {"clip_enabled": True, "clip_url": "https://example.invalid/old", "clip_volume": 15}
    defaults = {"clip_enabled": False, "clip_url": "", "clip_volume": 0}
    metrics = ["clip_play", "clip_cancel", "clip_status", "volume", "audio_request"]
    with closing(sqlite3.connect(path)) as c, closing(sqlite3.connect(tmp_path / "before.db")) as backup:
        for instance, config in [(owner, CONFIG | settings), (native, CONFIG | defaults | {"playback": "native"}), (reader, CONFIG | defaults)]:
            c.execute("INSERT INTO adapter_instances VALUES(?, 'SONOS', ?, ?, 1, 't','t')", (instance, instance, json.dumps(config)))
        for metric in metrics:
            c.execute(
                "INSERT INTO datapoints(id,name,data_type,mqtt_topic,created_at,updated_at) VALUES (?,?,?,?, 't','t')",
                (metric, metric, "STRING" if metric in ("clip_status", "audio_request") else "INTEGER", metric),
            )
            c.execute(
                """INSERT INTO adapter_bindings(id,datapoint_id,adapter_type,adapter_instance_id,direction,config,created_at,updated_at)
                VALUES(?,?,'SONOS',?,?,?,'t','t')""",
                (
                    metric,
                    metric,
                    native if metric == "audio_request" else owner,
                    "SOURCE" if metric in ("volume", "clip_status") else "DEST",
                    json.dumps({"metric": metric}),
                ),
            )
        c.execute("INSERT INTO logic_graphs(id,name,created_at,updated_at) VALUES ('sheet','sheet','t','t')")
        c.execute("INSERT INTO app_settings(key,value) VALUES ('sonos.last_request.old','40'),('sonos.cancelled.old.42','1'),('unrelated','1')")
        if version == 62:
            c.execute("INSERT INTO sonos_state(instance, number, result) VALUES (?,45,?)", (native, '{"op":"play"}'))
            c.execute("INSERT INTO sonos_state(instance, result, uncertain) VALUES (?,?,1)", (owner, '{"number":40,"phase":"accepted"}'))
            c.execute(
                "INSERT INTO sonos_effects(player,instance,binding,number,phase,clip) VALUES(?,?, 'clip_play',40,'owned','private')", (PLAYER, owner)
            )
        c.commit()
        copy_for_backup(c, backup)
    await db.connect()
    try:
        rows = await db.fetchall("SELECT * FROM adapter_instances")
        configs = {r["id"]: SonosConfig.model_validate_json(r["config"]) for r in rows}
        assert configs[owner].playback == configs[reader].playback == "read"
        assert configs[native].playback == "native" and configs[owner].player_id == PLAYER
        assert {r["id"] for r in await db.fetchall("SELECT * FROM adapter_bindings WHERE enabled=1")} == {"volume", "audio_request"}
        assert len(await db.fetchall("SELECT * FROM datapoints")) == 5
        assert await db.fetchone("SELECT 1 FROM logic_graphs WHERE id='sheet'")
        assert not await db.fetchall("SELECT * FROM app_settings WHERE key LIKE 'sonos.%'")
        assert await db.fetchone("SELECT 1 FROM app_settings WHERE key='unrelated'")
        if version == 62:
            assert (await db.fetchone("SELECT number FROM sonos_state WHERE instance=?", (native,)))["number"] == 45
            assert (await db.fetchone("SELECT result FROM sonos_state WHERE instance=?", (native,)))["result"] == '{"op":"play"}'
            assert (await db.fetchone("SELECT result FROM sonos_state WHERE instance=?", (owner,)))["result"] is None
            info = await diagnostics(db, owner, None)
            assert info["pending_effect"] == {"player": PLAYER, "number": 40, "phase": "owned"}
            assert "private" not in json.dumps(info)
            assert (await db.fetchone("SELECT clip FROM sonos_effects"))["clip"] == "private"
        else:
            assert await diagnostics(db, owner, None) is None
    finally:
        await db.disconnect()
    # Restore the previous schema with the previous application stopped.
    with closing(sqlite3.connect(path)) as live, closing(sqlite3.connect(tmp_path / "before.db")) as backup:
        restore_copy(backup, live)
        assert live.execute("SELECT max(version) FROM schema_version").fetchone() == (version,)
        assert live.execute("SELECT count(*) FROM adapter_bindings WHERE enabled=1").fetchone() == (5,)
        assert live.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    await db.connect()
    try:
        assert not await db.fetchone("SELECT 1 FROM adapter_bindings WHERE id='clip_play' AND enabled=1")
    finally:
        await db.disconnect()


async def test_partial_schema_replays_the_historical_migration():
    async with aiosqlite.connect(":memory:") as conn:
        await conn.execute("CREATE TABLE adapter_instances (id TEXT, adapter_type TEXT, config TEXT)")
        await conn.execute("""INSERT INTO adapter_instances VALUES ('existing', 'SONOS', '{"clip_enabled":true}')""")
        for _ in range(2):
            await database._migration_v62_sonos(conn)
            await database._migration_v63_retire_sonos_fixed(conn)
        assert await conn.execute_fetchall("SELECT config FROM adapter_instances") == [('{"playback":"read"}',)]
        assert await conn.execute_fetchall("SELECT instance, uncertain FROM sonos_state") == [("existing", 0)]
