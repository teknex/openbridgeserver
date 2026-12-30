"""One native AudioClip request on a dedicated, single-reader connection."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

import aiohttp

if TYPE_CHECKING:
    from sonos_websocket import SonosWebsocket

_TERMINAL = {"DONE", "DISMISSED", "ERROR", "INTERRUPTED"}


class StatusSocket(aiohttp.ClientWebSocketResponse):
    """Keep events that sonos-websocket consumes while waiting for replies."""

    scope: dict[str, str] | None = None
    events: list[tuple[str, str]]
    initial: bool

    async def receive(self, *args, **kwargs):
        msg = await super().receive(*args, **kwargs)
        if self.scope and msg.type == aiohttp.WSMsgType.TEXT:
            header, body = msg.json()
            if header.get("type") == "audioClipStatus" and all(header.get(k, v) == v for k, v in self.scope.items()):
                clips = body["audioClips"]
                if not isinstance(clips, list) or len(self.events) + len(clips) > 128:
                    raise ValueError("Invalid AudioClip snapshot")
                for clip in clips:
                    key, status = clip["id"], clip["status"]
                    if not isinstance(key, str) or not key.strip() or not isinstance(status, str):
                        raise ValueError("Invalid AudioClip event")
                    self.events.append((key, status))
                self.initial = True
        return msg

    async def next_event(self) -> None:
        if (await self.receive()).type != aiohttp.WSMsgType.TEXT:
            raise ConnectionError("AudioClip socket closed")
        await asyncio.sleep(0)  # Buffered unrelated events must not starve the deadline.

    async def wait_or_cancel(self, cancel: asyncio.Event) -> None:
        # Join the reader before letting cancel_clip read its own reply.
        async with asyncio.TaskGroup() as group:
            reader = group.create_task(self.next_event())
            signal = group.create_task(cancel.wait())
            _, pending = await asyncio.wait((reader, signal), return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()


class ClipRequest:
    def __init__(self, publish: Callable[[str], Awaitable[None]]) -> None:
        self.publish = publish
        self.cancel = asyncio.Event()
        self.cancel_by: float | None = None
        self.failure = "skipped"
        self.sent = False

    def disarm(self) -> None:
        # Include any outstanding load reply. Repeated controls share the first deadline.
        if self.cancel_by is None:
            self.cancel_by = asyncio.get_running_loop().time() + 2.8
        self.cancel.set()

    @staticmethod
    async def inspect_slot(client: SonosWebsocket, player: str) -> dict[str, str] | None:
        # A subscription lasts only for this connection. Never attach a new
        # request to a previous socket, even after a successful command.
        socket: StatusSocket = client.ws
        socket.scope = {"namespace": "audioClip:1", "playerId": player, "householdId": await client.get_household_id()}
        socket.initial = False
        socket.events = []
        tag = uuid.uuid4().hex
        header, _ = await client.send_command(dict(socket.scope, command="subscribe", cmdId=tag))
        if (
            header.get("success") is not True
            or header.get("response") != "subscribe"
            or any(header.get(k, v) != v for k, v in dict(socket.scope, cmdId=tag).items())
        ):
            return None
        async with asyncio.timeout(2):
            while not socket.initial:
                await socket.next_event()
        previous = dict(socket.events)
        if socket.closed or any(status not in _TERMINAL for status in previous.values()):
            return None
        socket.events.clear()
        return previous

    async def play(
        self, client: SonosWebsocket, player: str, url: str, volume: int, *, before_load, final_check, record, timeout: float, finish_at: float
    ) -> str:
        socket = client.ws
        previous = await self.inspect_slot(client, player)
        if previous is None or client.ws is not socket:
            return "skipped"
        if self.cancel.is_set():
            return "cancelled_before_load"

        # Keep a single reader on the subscription during SQLite and SOAP
        # waits. Join it before the client takes over reading the load reply.
        finished = asyncio.Event()

        async def observe():
            while not finished.is_set():
                await socket.wait_or_cancel(finished)

        # A broken subscription must not cancel a committing reservation.
        # Let before_load record ownership first so cleanup can clear it.
        reader = asyncio.create_task(observe())
        try:
            refusal = await before_load()
        finally:
            finished.set()
            await reader
        if refusal:
            return refusal
        if any(state not in _TERMINAL for _, state in socket.events):
            return "occupied"
        previous.update(socket.events)
        socket.events.clear()
        if client.ws is not socket or socket.closed:
            return "skipped"
        if refusal := final_check():
            return refusal
        self.sent = True
        self.failure = "load_unknown"
        header, data = await client.play_clip(url, volume=volume)
        # The client validates command and scope but some replies use response.
        if header.get("response", "loadAudioClip") != "loadAudioClip":
            return "load_unknown"
        if header["success"] is False:
            return "rejected"
        clip_id = data["id"]  # validated by the non-replaying client
        if clip_id in previous:
            return "load_unknown"
        await record("owned", clip_id)
        self.failure = "status_unknown"
        await self.publish("accepted")
        deadline = min(asyncio.get_running_loop().time() + timeout, finish_at)
        return await self._watch(client, socket, clip_id, deadline, record)

    async def _watch(self, client: SonosWebsocket, socket: StatusSocket, clip_id: str, deadline: float, record) -> str:
        # Bound all waits by one deadline. A timeout during cancel must still
        # let us process events already read while waiting for its reply.
        from sonos_websocket.exception import SonosWebsocketError

        active = cancelled = False
        while True:
            for key, status in socket.events:
                if key != clip_id:
                    continue
                if status == "ACTIVE" and not active:
                    active = True
                    await self.publish("active")
                if status in _TERMINAL:
                    return "done_without_active" if status == "DONE" and not active else status.lower()
            socket.events.clear()
            if not cancelled and self.cancel.is_set():
                cancelled = True
                self.failure = "cancel_unknown"
                await record("cancelling", clip_id)
                if client.ws is not socket or socket.closed:
                    return "cancel_unknown"
                deadline = min(deadline, self.cancel_by or asyncio.get_running_loop().time() + 2.9)
                acknowledgement = "cancel_unknown"
                try:
                    async with asyncio.timeout_at(deadline):
                        header, _ = await client.cancel_clip(clip_id)
                except (SonosWebsocketError, TimeoutError):
                    if not socket.events:
                        return "cancel_unknown"
                else:
                    if header.get("response", "cancelAudioClip") == "cancelAudioClip":
                        self.failure = "status_unknown"
                        acknowledgement = "cancel_accepted" if header["success"] else "cancel_rejected"
                await self.publish(acknowledgement)
            else:
                async with asyncio.timeout_at(deadline):
                    if cancelled:
                        await socket.next_event()
                    else:
                        await socket.wait_or_cancel(self.cancel)
