"""OBS announcement catalogue. Adapters call resolve(media_id, target)."""

import asyncio
import re
import secrets
import unicodedata
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from time import monotonic

from obs.adapters.webhook.ingress import address_allowed, parse_networks
from obs.audio.mp3 import duration_seconds
from obs.config import get_settings
from obs.db.database import Database, get_db

MAX_BYTES = 20 * 1024 * 1024
MAX_LINKS = 256
LIFETIME = 120
PLAYER_PATH = "/api/audio/clip.mp3"


async def catalogue(db: Database) -> dict:
    rows = await db.fetchall("SELECT media_id, name, duration, length(audio) AS size FROM audio_clips ORDER BY name_key")
    return {"items": [dict(row) for row in rows], "used_bytes": sum(row["size"] for row in rows), "max_bytes": MAX_BYTES}


async def add(db: Database, name: str, data: bytes) -> dict:
    """Insert within the caller's atomic audit transaction."""
    name = " ".join(unicodedata.normalize("NFKC", name).split())
    if not name or len(name) > 120 or any(unicodedata.category(c) in {"Cc", "Cf"} for c in name):
        raise ValueError("invalidName")
    key = name.casefold()
    duration = await asyncio.to_thread(duration_seconds, data)
    if await db.fetchone("SELECT 1 FROM audio_clips WHERE name_key=?", (key,)):
        raise ValueError("duplicate")
    row = await db.fetchone("SELECT coalesce(sum(length(audio)), 0) AS used FROM audio_clips")
    if row["used"] + len(data) > MAX_BYTES:
        raise ValueError("quota")
    media_id = "clip_" + secrets.token_hex(16)
    await db.execute("INSERT INTO audio_clips(media_id, name, name_key, duration, audio) VALUES (?,?,?,?,?)", (media_id, name, key, duration, data))
    return {"media_id": media_id, "name": name, "duration": duration, "size": len(data)}


@dataclass(frozen=True)
class Playback:
    url: str = field(repr=False)
    duration: float
    expires_at: datetime


@dataclass(frozen=True)
class _Grant:
    media_id: str
    target: str
    deadline: float
    data: bytes = field(repr=False)


_grants: dict[str, _Grant] = {}


def clear_links() -> None:
    _grants.clear()


def _expire() -> None:
    now = monotonic()
    for token, grant in list(_grants.items()):
        if grant.deadline <= now:
            del _grants[token]


class ResolutionError(Exception):
    """An unavailable recording or delivery route. Never use fallback audio."""


async def resolve(media_id: str, target: str) -> Playback:
    """Issue a separate bearer URL per target. Player addresses can change."""
    if not isinstance(media_id, str) or not re.fullmatch(r"clip_[0-9a-f]{32}", media_id):
        raise ResolutionError("invalid_id")
    if not isinstance(target, str) or not target.strip():
        raise ResolutionError("missing_target")
    config = get_settings().audio
    if not config.base_url or not config.allowed_networks:
        raise ResolutionError("delivery_disabled")

    # The same lifecycle lock protects deletion, reset and full restore.
    db = get_db()
    async with db.transaction():
        row = await db.fetchone("SELECT duration, audio FROM audio_clips WHERE media_id=?", (media_id,))
        if row is None:
            raise ResolutionError("not_found")
        _expire()
        retained = {grant.media_id: grant.data for grant in _grants.values()}
        data = retained.setdefault(media_id, row["audio"])
        if len(_grants) >= MAX_LINKS or sum(map(len, retained.values())) > MAX_BYTES:
            raise ResolutionError("capacity")
        token = secrets.token_urlsafe(32)
        _grants[token] = _Grant(media_id, target, monotonic() + LIFETIME, data)
        return Playback(
            f"{str(config.base_url).rstrip('/')}{PLAYER_PATH}?token={token}", row["duration"], datetime.now(UTC) + timedelta(seconds=LIFETIME)
        )


def retrieve(token: str, address: str | None) -> bytes | None:
    _expire()
    grant = _grants.get(token)
    networks = get_settings().audio.allowed_networks
    if grant and networks and address_allowed(address, parse_networks(networks)):
        return grant.data
    return None
