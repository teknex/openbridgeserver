"""Catalogue access, quota, validation, audit and player authorization."""

import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest

from obs import audio, config
from obs.api import setup
from obs.api.audit import AuditLogWriter
from obs.api.auth import create_access_token, hash_api_key
from obs.audio.mp3 import MAX_FILE_BYTES, duration_seconds
from obs.db import database
from obs.main import create_app

API = "/api/v1/audio"
# Layer III, 48 kHz mono silence, 24 ms per frame. No external encoder required.
FRAME = b"\xff\xfb\x94\xc0" + bytes(380)
SMALL = b"\xff\xfb\x54\xc0" + bytes(188)
CLIP = FRAME * 10


def tagged(size, data=CLIP):
    length = size - len(data) - 10
    return b"ID3\x04\0\0" + bytes((length >> shift) & 127 for shift in (21, 14, 7, 0)) + bytes(length) + data


def info(count):
    return FRAME[:21] + b"Xing\0\0\0\1" + count.to_bytes(4) + FRAME[33:]


def gapless_info(count):
    # Two 12-bit LAME fields specify 576 samples of delay and 576 of end padding.
    return info(count)[:33] + b"LAME3.100" + bytes(12) + b"\x24\x02\x40" + FRAME[57:]


def test_stream_duration_and_sizes():
    for size in (MAX_FILE_BYTES - 1, MAX_FILE_BYTES):
        assert duration_seconds(tagged(size)) == 0.24
    assert duration_seconds(tagged(5000, (FRAME + SMALL) * 5)) == 0.24
    assert duration_seconds(CLIP + b"TAG" + bytes(125)) == 0.24
    assert duration_seconds(FRAME * 1249) < 30
    assert duration_seconds(FRAME * 1250) == 30
    assert duration_seconds(info(10) + CLIP) == 0.24
    assert duration_seconds(FRAME[:21] + b"Xing" + FRAME[25:] + CLIP) == 0.24
    assert duration_seconds(gapless_info(1251) + FRAME * 1251) == 30
    assert duration_seconds((b"\xff\xf3\x84\xc0" + bytes(188)) * 10) == 0.24
    assert duration_seconds((b"\xff\xfb\x94\x00" + bytes(380)) * 10) == 0.24
    assert duration_seconds((b"\xff\xf3\x84\x00" + bytes(188)) * 10) == 0.24
    with pytest.raises(ValueError, match="tooLarge"):
        duration_seconds(tagged(MAX_FILE_BYTES + 1))
    for frames in (1251, 1300):
        with pytest.raises(ValueError, match="tooLong"):
            duration_seconds(FRAME * frames)
    # A plausible but misleading ID3 TLEN must never shorten the stream.
    with pytest.raises(ValueError, match="tooLong"):
        duration_seconds(b"ID3\x03\0\0\0\0\0\x0cTLEN\0\0\0\2\0\0\0" + b"1" + FRAME * 1251)


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"ID3",
        b"ID3\x04\0\0\xff\0\0\0",
        b"ID3\x01" + bytes(10),
        tagged(45, b""),
        b"RIFF" + CLIP,
        CLIP[:-1],
        CLIP + b"x",
        CLIP + b"\xff\xf1\x94\0",
        CLIP + b"\xff\xeb\x94\0",
        b"\xff\xfb\xf4\0",
        b"\xff\xfb\x9c\0",
        CLIP + b"\xff\xfb\x90\0",
        CLIP + FRAME[:4] + b"\xff" * 380 + CLIP,
        (FRAME[:4] + b"\xff" * 380) * 6,
        info(11) + CLIP,
        info(1) + CLIP,
        info(0),
        b"\xff\xf3\x10\0" + bytes(17) + b"Xing" + bytes(1),
        b"ID3\x04\0\x10" + bytes(14),
    ],
)
def test_invalid(data):
    with pytest.raises(ValueError, match="invalidMp3"):
        duration_seconds(data)


@pytest.fixture
async def api(tmp_path, monkeypatch):
    config.override_settings(config.Settings(audio=config.AudioSettings(base_url="http://obs:8080/", allowed_networks=["127.0.0.0/24"])))
    db = database.Database(str(tmp_path / "test.db"))
    monkeypatch.setattr(database, "_db", db)
    monkeypatch.setattr(setup, "_setup_required", False)
    await db.connect()
    await db.execute_and_commit("""INSERT INTO users(id,username,password_hash,created_at,is_admin)
                               VALUES ('a','admin','x','now',1), ('b','other','x','now',0)""")
    await db.execute_and_commit("INSERT INTO api_keys(id,name,key_hash,owner,created_at) VALUES ('k','k',?,'admin','now')", (hash_api_key("key"),))
    try:
        transport = httpx.ASGITransport(app=create_app(), raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://obs:8080", headers=bearer("admin")) as client:
            yield client
    finally:
        audio.clear_links()
        await db.disconnect()


def bearer(user):
    return {"Authorization": f"Bearer {create_access_token(user)}"}


async def upload(api, name="Bell", data=CLIP):
    return await api.post(API, data={"name": name}, files={"file": ("untrusted.mp3", data)})


@pytest.mark.parametrize("header", [info(21), info(21).replace(b"Xing", b"Info"), gapless_info(21)], ids=["xing", "info", "gapless"])
async def test_upload_rejects_skipped_frames_even_with_encoder_metadata(api, header):
    damaged = CLIP + FRAME[:4] + b"\xff" * 380 + CLIP
    response = await upload(api, data=header + damaged)
    assert response.status_code == 400
    assert response.json()["detail"] == "invalidMp3"
    assert (await api.get(API)).json()["items"] == []


async def test_admin_only_and_audit(api, monkeypatch):
    config.get_settings().audio = config.AudioSettings()
    response = await upload(api, "  BELL  Å  ")
    assert response.status_code == 201, response.text
    extra = await api.post(API, data={"name": "Other"}, files=[("file", ("a.mp3", CLIP)), ("file", ("b.mp3", CLIP))])
    assert extra.json()["detail"] == "oneFile"
    clip = response.json()
    media_id = clip["media_id"]
    assert clip == {"media_id": media_id, "name": "BELL Å", "duration": 0.24, "size": len(CLIP)}
    path = f"{API}/{media_id}"
    for headers, status in (({}, 401), (bearer("other"), 403), ({"X-API-Key": "key"}, 403)):
        api.headers = headers
        assert (await api.get(API)).status_code == status
        assert (await api.get(path + "/preview")).status_code == status
        assert (await upload(api)).status_code == status
        assert (await api.delete(path)).status_code == status
    api.headers = bearer("admin")
    for name, data, code in [
        ("  ", CLIP, "invalidName"),
        ("x" * 121, CLIP, "invalidName"),
        ("a\u200bb", CLIP, "invalidName"),
        ("bell\tA\u030a", CLIP * 2, "duplicate"),
        ("a", b"x", "invalidMp3"),
        ("b", tagged(MAX_FILE_BYTES + 1), "tooLarge"),
    ]:
        assert (await upload(api, name, data)).json()["detail"] == code
    assert (await api.get(API)).json() == {"items": [clip], "used_bytes": len(CLIP), "max_bytes": audio.MAX_BYTES}
    assert (await api.get(path + "/preview")).content == CLIP
    assert not audio._grants
    db = database.get_db()
    events = await db.fetchall("SELECT outcome, resource_id FROM audit_log_entries WHERE action='audio.uploaded'")
    assert {r["outcome"] for r in events} == {"success", "failed", "denied"}
    assert [r["resource_id"] for r in events if r["outcome"] == "success"] == [media_id]
    # Reject the final success audit and prove neither write survives.
    with monkeypatch.context() as patch:
        patch.setattr(AuditLogWriter, "write_contract", AsyncMock(side_effect=RuntimeError))
        assert (await upload(api)).status_code == 500
        assert (await api.delete(path)).status_code == 500
    assert (await api.get(API)).json()["items"] == [clip]
    assert (await api.delete(path)).status_code == 204
    assert (await api.delete(path)).status_code == 404
    assert (await api.get(path + "/preview")).status_code == 404
    assert (await api.get(API)).json()["used_bytes"] == 0
    row = await db.fetchone("SELECT resource_id FROM audit_log_entries WHERE action='audio.deleted' AND outcome='success'")
    assert row["resource_id"] == media_id


async def test_races(api):
    results = await asyncio.gather(upload(api, "same"), upload(api, "SAME"))
    assert sorted(r.status_code for r in results) == [201, 409]
    first = (await api.get(API)).json()["items"][0]
    await api.delete(f"{API}/{first['media_id']}")
    data = tagged(MAX_FILE_BYTES)
    for i in range(9):
        assert (await upload(api, str(i), data)).status_code == 201
    last = await asyncio.gather(upload(api, "a", data), upload(api, "b", data))
    assert sorted(r.status_code for r in last) == [201, 413]
    assert (await api.get(API)).json()["used_bytes"] == 20 * 1024**2
    assert (await upload(api, "overflow")).json()["detail"] == "quota"


async def test_resolution_errors(api, monkeypatch):
    settings = config.get_settings()
    media_id = (await upload(api)).json()["media_id"]
    for invalid in (None, "", "http://other", "../name"):
        with pytest.raises(audio.ResolutionError, match="invalid_id"):
            await audio.resolve(invalid, "player")
    for target in (None, "  "):
        with pytest.raises(audio.ResolutionError, match="missing_target"):
            await audio.resolve(media_id, target)
    with pytest.raises(audio.ResolutionError, match="not_found"):
        await audio.resolve("clip_" + "a" * 32, "player")
    with pytest.raises(ValueError):
        config.AudioSettings(base_url="https://user:pass@obs")
    with pytest.raises(ValueError):
        config.AudioSettings(allowed_networks=["not an IP"])
    for base in (None, "http://obs"):
        with monkeypatch.context() as patch:
            patch.setattr(settings, "audio", config.AudioSettings(base_url=base))
            with pytest.raises(audio.ResolutionError, match="delivery_disabled"):
                await audio.resolve(media_id, "player")
    monkeypatch.setattr(audio, "MAX_LINKS", 2)
    a = await audio.resolve(media_id, "a")
    b = await audio.resolve(media_id, "b")
    assert a.url != b.url and a.duration == b.duration == 0.24
    assert a.url not in repr(a)
    grants = list(audio._grants.values())
    assert grants[0].data is grants[1].data
    assert {g.target for g in grants} == {"a", "b"}
    with pytest.raises(audio.ResolutionError, match="capacity"):
        await audio.resolve(media_id, "c")
    assert (await api.get(a.url)).content == CLIP
    await api.delete(f"{API}/{media_id}")
    replacement = (await upload(api)).json()["media_id"]
    monkeypatch.setattr(audio, "MAX_LINKS", 10)
    monkeypatch.setattr(audio, "MAX_BYTES", len(CLIP))
    with pytest.raises(audio.ResolutionError, match="capacity"):
        await audio.resolve(replacement, "c")
    monkeypatch.setattr(audio, "monotonic", lambda: grants[1].deadline)
    await audio.resolve(replacement, "c")
    assert len(audio._grants) == 1


@pytest.mark.parametrize("method", ["GET", "HEAD"])
async def test_player_access(api, method, monkeypatch):
    media_id = (await upload(api)).json()["media_id"]
    now = 10.0
    monkeypatch.setattr(audio, "monotonic", lambda: now)
    link = await audio.resolve(media_id, "one")
    api.headers.clear()
    for suffix in ("", "?token=bad", "?token=" + media_id):
        response = await api.request(method, audio.PLAYER_PATH + suffix)
        assert response.status_code == 404 and response.headers["cache-control"] == "no-store"
    for path in ("/api/audio", "/api/audio/other.mp3", "/api/audio/resolve"):
        assert (await api.request(method, path)).status_code == 404
    assert (await api.post(link.url)).status_code == 405
    setup.set_setup_required(True)
    assert (await api.request(method, link.url)).status_code == 503
    setup.set_setup_required(False)
    for source in (None, ("bad", 0), ("192.168.1.1", 1)):
        transport = httpx.ASGITransport(app=api._transport.app, client=source)
        async with httpx.AsyncClient(transport=transport) as denied:
            assert (await denied.request(method, link.url, headers={"X-Forwarded-For": "127.0.0.1"})).status_code == 404
    api.headers = bearer("admin")
    assert (await api.delete(f"{API}/{media_id}")).status_code == 204
    assert (await upload(api, data=CLIP * 2)).json()["media_id"] != media_id
    with pytest.raises(audio.ResolutionError, match="not_found"):
        await audio.resolve(media_id, "new")
    api.headers.clear()
    now += 119.99
    response = await api.request(method, link.url)
    assert response.status_code == 200
    assert response.headers["content-type"] == "audio/mpeg"
    assert response.headers["content-length"] == str(len(CLIP))
    assert response.headers["cache-control"] == "no-store"
    assert response.content == (CLIP if method == "GET" else b"")
    now = 130.0
    assert (await api.request(method, link.url)).status_code == 404
    assert not audio._grants


async def test_delete_waits_for_issuance(api, monkeypatch):
    media_id = (await upload(api)).json()["media_id"]
    db = database.get_db()
    fetched = asyncio.Event()
    release = asyncio.Event()
    read = db.fetchone

    async def paused(sql, params=()):
        result = await read(sql, params)
        if "SELECT duration" in sql:
            fetched.set()
            await release.wait()
        return result

    monkeypatch.setattr(db, "fetchone", paused)
    issuing = asyncio.create_task(audio.resolve(media_id, "first"))
    await asyncio.wait_for(fetched.wait(), 3)
    deleting = asyncio.create_task(api.delete(f"{API}/{media_id}"))
    await asyncio.sleep(0)
    release.set()
    link = await issuing
    assert (await deleting).status_code == 204
    assert (await api.get(link.url)).content == CLIP
    with pytest.raises(audio.ResolutionError, match="not_found"):
        await audio.resolve(media_id, "second")
