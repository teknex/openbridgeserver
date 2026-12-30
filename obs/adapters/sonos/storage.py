"""Commit intent before dispatch. An unfinished effect fences the physical player."""

import json

from obs.db.database import get_db


async def allocate(owner, key):
    db = get_db()
    async with db.transaction():
        await db.execute(
            """INSERT INTO sonos_state(instance,number,event) VALUES(?,1,?)
             ON CONFLICT(instance) DO UPDATE SET number=number+1,event=excluded.event""",
            (owner, key),
        )
        return (await db.fetchone("SELECT number FROM sonos_state WHERE instance=?", (owner,)))["number"]


async def outcome(owner, status):
    db = get_db()
    async with db.transaction():
        await db.execute(
            """INSERT INTO sonos_state(instance,result) VALUES(?,?)
             ON CONFLICT(instance) DO UPDATE SET result=excluded.result""",
            (owner, json.dumps(status)),
        )


async def load(owner, player):
    db = get_db()
    row = await db.fetchone("SELECT * FROM sonos_state WHERE instance=?", (owner,))
    pending = await db.fetchone("SELECT * FROM sonos_effects WHERE player=? OR instance=?", (player, owner))
    return dict(row or {}), dict(pending or {})


async def pending_effect(db, owner, player):
    """Project durable evidence without disclosing a clip ID or the stored request."""
    from .contract import Play

    row = await db.fetchone(
        "SELECT player, number, phase, event FROM sonos_effects WHERE instance=? OR player=? ORDER BY instance=? DESC LIMIT 1",
        (owner, player, owner),
    )
    if not row:
        return None
    detail = {key: row[key] for key in ("player", "number", "phase")}
    try:
        request = Play.model_validate_json(row["event"] or "")
    except ValueError:
        return detail
    return detail | request.model_dump(include={"session", "episode", "order"})


async def begin(owner, player, binding, number, event, deadline):
    db = get_db()
    async with db.transaction():
        await db.execute(
            """INSERT INTO sonos_effects(player,instance,binding,number,event,deadline,phase)
            VALUES(?,?,?,?,?,?,'loading')""",
            (player, owner, str(binding), number, event, deadline),
        )


async def effect(player, owner, number, phase, clip=None):
    db = get_db()
    async with db.transaction():
        args = (player, owner, number)
        match = "WHERE player=? AND instance=? AND number=?"
        if phase:
            # An immediate disarm may already have advanced the worker to
            # cancelling while the control waited for the allocation lock.
            if phase == "cancel_requested":
                match += " AND phase <> 'cancelling'"
            await db.execute("UPDATE sonos_effects SET phase=?,clip=coalesce(?,clip) " + match, (phase, clip, *args))
        else:
            await db.execute("DELETE FROM sonos_effects " + match, args)


async def recover(owner, player):
    db = get_db()
    async with db.transaction():
        if await db.fetchone("SELECT 1 FROM sonos_effects WHERE instance=? AND player<>?", (owner, player)):
            raise ValueError("Reconcile the original player first")
        await db.execute("DELETE FROM sonos_effects WHERE player=?", (player,))


async def valid_topology(owner, bindings):
    """Check persisted objects too, including older imports and partially loaded rows."""
    from .contract import METRICS

    rows = await get_db().fetchall(
        """SELECT b.id, d.data_type, EXISTS (
              SELECT 1 FROM adapter_bindings s WHERE s.datapoint_id=b.datapoint_id
              AND s.id<>b.id AND s.enabled=1 AND s.adapter_type<>'MESSAGE'
            ) AS shared
            FROM adapter_bindings b LEFT JOIN datapoints d ON d.id=b.datapoint_id
            WHERE b.adapter_instance_id=? AND b.enabled=1""",
        (owner,),
    )
    expected = {str(b.id): METRICS[b.config["metric"]] for b in bindings}
    for row in rows:
        spec = expected.get(row["id"])
        if not spec or row["data_type"] != spec["type"] or row["shared"] and spec["mode"] != "read":
            return False
    return True
