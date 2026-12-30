"""Session admission and native playback. Only workers wait on a player."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from datetime import timedelta
from time import monotonic
from typing import TYPE_CHECKING

from obs import audio

from . import storage
from .clips import ClipRequest
from .contract import Cancel, Close, Play, now, parse

if TYPE_CHECKING:
    from .adapter import SonosAdapter

LIMIT = 512
IDLE = 15.0


@dataclass
class Job:
    play: Play
    binding: uuid.UUID
    number: int
    request: ClipRequest
    until: float
    task: asyncio.Task | None = None
    finish: str | None = None
    pending: bool = False
    stopped: asyncio.Event = field(default_factory=asyncio.Event)

    @property
    def key(self):
        return self.play.episode, self.play.order

    def refusal(self, media):
        if self.request.cancel.is_set():
            return "cancelled_before_load"
        if monotonic() >= self.until or now() >= min(self.play.deadline, media.expires_at):
            return "expired"
        return None


def status(item, phase, reason="", number=None, finish=None):
    scope = item.model_dump(include={"session", "episode", "order", "op"}) if item else {}
    return {"v": 1, "op": "play", **scope, "number": number, "phase": phase, "reason": reason, "time": now().isoformat(), "finish_by": finish}


class Announcements:
    def __init__(self, adapter: SonosAdapter):
        self.adapter = adapter
        self.owner = str(adapter._instance_id)
        self.player = adapter._cfg.player_id
        self.session = uuid.uuid4().hex
        self.seen = {}
        self.latest = {}
        self.high = {}
        self.cancelled = set()
        self.closed = set()
        self.idle = {}
        self.active = None
        self.replacement = None
        self.draining = False
        self.tasks = set()

    def spawn(self, coro):
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def submit(self, binding, value):
        try:
            item = parse(value, binding.config["metric"] == "audio_request")
        except (ValueError, RecursionError):
            await self.emit(status(None, "rejected", "invalid"))
            return
        async with self.adapter._commands:
            if item.session != self.session or self.draining or self is not self.adapter.audio or not self.adapter.admitting:
                result = status(item, "rejected", "session")
            elif isinstance(item, Play):
                result = await self.admit(item, binding.id)
            else:
                result = await self.cancel(item)
            if not self.draining and len(self.closed) + len(self.cancelled) + len(self.seen) >= LIMIT:
                self.draining = True
                self.spawn(self.rotate())
        await self.emit(result)

    async def rotate(self):
        for timer in self.idle.values():
            timer.cancel()
        for job in (self.active, self.replacement):
            if job:
                job.request.cancel.set()
                await job.stopped.wait()
        if self is self.adapter.audio and self.adapter._task:
            self.adapter.audio = Announcements(self.adapter)
            await self.adapter.ready()

    async def cancel(self, item: Cancel | Close):
        episode = item.episode
        closing = isinstance(item, Close)
        if closing:
            self.closed.add(episode)
            self.clear_idle(episode)
        else:
            key = episode, item.order
            if key not in self.seen:
                self.cancelled.add(key)
        matched = None
        for job in (self.active, self.replacement):
            if job and job.play.episode == episode and (closing or item.order == job.play.order):
                matched = job
                job.request.disarm()
                if job.pending:
                    try:
                        await storage.effect(self.player, self.owner, job.number, "cancel_requested")
                    except Exception:  # noqa: BLE001
                        self.adapter.block()
                        return status(item, "unknown", "storage", job.number)
        if matched:
            return status(item, "cancel_requested", number=matched.number)
        if closing:
            return status(item, "closed")
        # A terminal play has no worker. Keep its evidence and number, but
        # acknowledge the control under its own operation and timestamp.
        previous = self.latest.get(key)
        if previous:
            return status(item, previous["phase"], previous["reason"], previous["number"], previous["finish_by"])
        return status(item, "cancelled_before_load")

    async def admit(self, item, binding):
        key = item.episode, item.order
        if key in self.seen:
            if self.seen[key] != item:
                return status(item, "rejected", "conflict")
            return self.latest[key]
        self.seen[key] = item
        remaining = (item.deadline - now()).total_seconds()
        until = monotonic() + remaining
        previous = self.high.get(item.episode, 0)
        self.high[item.episode] = max(previous, item.order)
        reason = ""
        if item.episode in self.closed or key in self.cancelled:
            reason = "closed" if item.episode in self.closed else "cancelled"
        elif item.order <= previous:
            reason = "superseded"
        elif not 0 < remaining <= 5:
            reason = "expired"
        elif item.volume > self.adapter._cfg.volume_limit:
            reason = "volume"
        elif self.adapter.blocked:
            reason = "recovery"
        elif self.replacement or self.active and item.priority <= self.active.play.priority:
            reason = "busy"
        if reason:
            self.latest[key] = status(item, "busy" if reason == "busy" else "skipped", reason)
        else:
            try:
                number = await storage.allocate(self.owner, item.model_dump_json())
            except Exception:  # noqa: BLE001 - a failed commit may have consumed the number
                self.adapter.block()
                self.latest[key] = status(item, "failed", "storage")
                return self.latest[key]

            async def progress(phase):
                await self.report(job, phase)

            job = Job(item, binding, number, ClipRequest(progress), until)
            old = self.active
            if old:
                self.replacement = job
            else:
                self.active = job
            self.latest[key] = status(item, "received", number=number)
            job.task = self.spawn(self.run(job, old))
        return self.latest[key]

    async def emit(self, result):
        await self.adapter.publish_audio(result)
        await self.adapter.ready()

    async def report(self, job, phase, reason=""):
        result = status(job.play, phase, reason, job.number, job.finish)
        self.latest[job.key] = result
        await self.emit(result)

    def clear_idle(self, episode):
        timer = self.idle.pop(episode, None)
        if timer:
            timer.cancel()

    def expire(self, episode):
        self.idle.pop(episode, None)
        self.closed.add(episode)

    async def eligible(self, job, media):
        if refusal := job.refusal(media):
            return refusal
        state = await self.adapter._read()
        if state["mute"]:
            return "muted"
        if state["group_members"] != self.player:
            return "grouped"
        if job.play.episode in self.closed:
            return "closed"
        if self.adapter.blocked or self.draining or self is not self.adapter.audio or not self.adapter.admitting:
            return "recovery"
        return job.refusal(media)

    async def dispatch(self, job, old):
        item = job.play
        async with asyncio.timeout_at(job.until - monotonic() + asyncio.get_running_loop().time()):
            media = await audio.resolve(item.media_id, self.player)
            if refusal := await self.eligible(job, media):
                return refusal
            if old:
                async with self.adapter._client() as (_, capability):
                    if capability != "supported":
                        return capability
                if refusal := await self.eligible(job, media):
                    return refusal
                old.request.cancel.set()
                await old.stopped.wait()
                if refusal := await self.eligible(job, media):
                    return refusal
                self.active = job
                self.replacement = None
        async with self.adapter._client() as (client, capability):
            if capability != "supported":
                return "capability_" + capability

            async def before_load():
                if refusal := await self.eligible(job, media):
                    return refusal
                try:
                    await storage.begin(self.owner, self.player, job.binding, job.number, item.model_dump_json(), item.start_by)
                except Exception:  # noqa: BLE001 - an ambiguous reservation must fence the player
                    self.adapter.block()
                    return "storage"
                job.pending = True
                if self.adapter.blocked or self.draining or item.episode in self.closed:
                    return "closed" if item.episode in self.closed else "recovery"
                if refusal := job.refusal(media):
                    return refusal
                self.clear_idle(item.episode)
                return None

            async def record(phase, clip):
                await storage.effect(self.player, self.owner, job.number, phase, clip)

            timeout = media.duration + 5
            job.finish = (item.deadline + timedelta(seconds=timeout)).isoformat()
            return await job.request.play(
                client,
                self.player,
                media.url,
                item.volume,
                before_load=before_load,
                record=record,
                timeout=timeout,
                finish_at=asyncio.get_running_loop().time() + job.until - monotonic() + timeout,
            )

    async def run(self, job, old):
        result = None
        try:
            result = await self.dispatch(job, old)
        except audio.ResolutionError as error:
            result = str(error)
        except TimeoutError:
            result = job.request.failure if job.request.sent else "expired"
        except Exception:  # noqa: BLE001 - never expose transport exceptions containing a bearer link
            result = job.request.failure if job.request.sent else "unavailable"
        finally:
            result = result or job.request.failure
            unknown = job.request.sent and result.endswith("_unknown")
            try:
                if job.pending:
                    if unknown:
                        self.adapter.block()
                    else:
                        await storage.effect(self.player, self.owner, job.number, None)
            except Exception:  # noqa: BLE001
                self.adapter.block()
                result = "storage"
            if self.active is job:
                self.active = None
            if self.replacement is job:
                self.replacement = None
            job.stopped.set()
            if job.request.sent and job.play.episode not in self.closed and not self.draining:
                self.clear_idle(job.play.episode)
                self.idle[job.play.episode] = asyncio.get_running_loop().call_later(IDLE, self.expire, job.play.episode)
            if unknown:
                await self.report(job, "unknown", result)
            elif result in ("done", "done_without_active", "dismissed", "interrupted", "rejected", "cancelled_before_load"):
                await self.report(job, result)
            elif result in ("error", "storage"):
                await self.report(job, "failed", result)
            else:
                await self.report(job, "skipped", result)

    def inhibit(self):
        self.draining = True
        for timer in self.idle.values():
            timer.cancel()
        for job in (self.replacement, self.active):
            if job:
                job.request.cancel.set()

    async def stop(self):
        self.inhibit()
        tasks = self.tasks - {asyncio.current_task()}
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=2.8)
            for task in pending:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
