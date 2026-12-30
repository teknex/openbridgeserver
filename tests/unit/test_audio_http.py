"""Runnable adapter example against real HTTP listeners on an isolated OBS database.

Run with tools/with-venv pytest tests/unit/test_audio_http.py
"""

import asyncio
import logging
import os
import socket
from contextlib import AsyncExitStack, asynccontextmanager

import httpx
import pytest
import uvicorn
from fastapi import FastAPI, Request, Response

from obs import audio, config
from obs.adapters.webhook.access_log import install_webhook_access_log_filter
from obs.api import setup
from obs.api.auth import create_access_token
from obs.db import database
from obs.main import create_app


async def playback_for(sheet: dict, target: str) -> audio.Playback:
    """The adapter owns target selection. Give only the URL to the player."""
    return await audio.resolve(sheet["media_id"], target)


@asynccontextmanager
async def listener(app, address="127.0.0.1"):
    with socket.socket() as sock:
        sock.bind((address, 0))
        server = uvicorn.Server(
            uvicorn.Config(app, log_config=None, lifespan="off", forwarded_allow_ips="127.0.0.1" if address == "127.0.0.1" else "")
        )
        task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    await asyncio.sleep(0.01)
            yield f"http://{address}:{sock.getsockname()[1]}"
        finally:
            server.should_exit = True
            await task


async def test_four_players(tmp_path, monkeypatch, caplog):
    # The default uses distinct loopback addresses. The namespace check can
    # assign a private subnet to its own interface instead.
    subnet = os.getenv("OBS_TEST_AUDIO_SUBNET", "127.0.1")
    settings = config.Settings()
    config.override_settings(settings)
    db = database.Database(str(tmp_path / "audio.sqlite"))
    monkeypatch.setattr(database, "_db", db)
    monkeypatch.setattr(setup, "_setup_required", False)
    install_webhook_access_log_filter()
    caplog.set_level(logging.WARNING, logger="httpx")
    caplog.set_level(logging.INFO, logger="uvicorn.access")
    async with AsyncExitStack() as stack:
        await db.connect()
        stack.push_async_callback(db.disconnect)
        stack.callback(audio.clear_links)
        backend = await stack.enter_async_context(listener(create_app()))
        proxy = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
        upstream = await stack.enter_async_context(httpx.AsyncClient(base_url=backend, trust_env=False))

        @proxy.api_route(audio.PLAYER_PATH, methods=["GET", "HEAD"])
        async def forward(request: Request):
            headers = {"X-Forwarded-For": request.client.host}
            response = await upstream.request(request.method, audio.PLAYER_PATH, params=request.query_params, headers=headers)
            return Response(response.content, response.status_code, headers=response.headers)

        base = await stack.enter_async_context(listener(proxy, subnet + ".1"))
        await db.execute_and_commit("INSERT INTO users(id,username,password_hash,created_at,is_admin) VALUES ('a','admin','x','now',1)")
        headers = {"Authorization": f"Bearer {create_access_token('admin')}"}
        delivery = {"enabled": True, "base_url": base, "allowed_networks": [subnet + ".0/28"]}
        assert (await upstream.put("/api/v1/audio/delivery", json=delivery, headers=headers)).status_code == 200
        players = []
        for suffix in (2, 2, 3, 4, 5, 99):
            transport = httpx.AsyncHTTPTransport(local_address=f"{subnet}.{suffix}")
            players.append(await stack.enter_async_context(httpx.AsyncClient(transport=transport)))
        data = (b"\xff\xfb\x94\xc0" + bytes(380)) * 1250
        async with db.transaction():
            clip = await audio.add(db, "Bell", data)
        sheet = {"media_id": clip["media_id"]}
        links = [await playback_for(sheet, target) for target in ("hall", "kitchen", "office", "entry")]
        assert len({link.url for link in links}) == 4
        link = links[0]
        head = await players[0].head(link.url)
        assert not head.content and int(head.headers["content-length"]) == len(data)
        assert head.headers["content-type"] == "audio/mpeg"
        responses = await asyncio.gather(*(players[i].get(item.url) for i, item in enumerate(links)))
        assert all(r.content == data and r.headers["content-type"] == "audio/mpeg" for r in responses)
        assert (await players[4].get(link.url)).content == data
        for method in ("HEAD", "GET"):
            denied = await players[5].request(method, link.url, headers={"X-Forwarded-For": subnet + ".2"})
            assert denied.status_code == 404
        assert (await players[0].get(base + "/api/v1/audio")).status_code == 404
        async with players[0].stream("GET", link.url) as transfer:
            chunks = transfer.aiter_bytes(4096)
            prefix = await anext(chunks)
            async with db.transaction():
                await db.execute("DELETE FROM audio_clips")
                replacement = await audio.add(db, "Bell", data[:3840])
            assert replacement["media_id"] != sheet["media_id"]
            with pytest.raises(audio.ResolutionError, match="not_found"):
                await playback_for(sheet, "hall")
            assert prefix + b"".join([part async for part in chunks]) == data
        assert (await players[1].get(links[1].url)).content == data
        assert (await upstream.put("/api/v1/audio/delivery", json=delivery | {"enabled": False}, headers=headers)).status_code == 200
        assert (await players[0].get(link.url)).status_code == 404
        with pytest.raises(audio.ResolutionError, match="delivery_disabled"):
            await playback_for(replacement, "hall")
        assert (await upstream.put("/api/v1/audio/delivery", json=delivery | {"base_url": backend}, headers=headers)).status_code == 200
        assert (await players[1].head(links[1].url)).status_code == 404
        direct = await playback_for(replacement, "hall")
        assert direct.url.startswith(backend + audio.PLAYER_PATH)
        assert (await players[0].get(direct.url)).content == data[:3840]
        assert (await players[5].get(direct.url)).status_code == 404
        records = caplog.text.splitlines()
        for status in ("200", "404"):
            assert any(status in line and "token=[redacted]" in line for line in records)
        for item in [*links, direct]:
            assert item.url.split("=")[1] not in caplog.text
