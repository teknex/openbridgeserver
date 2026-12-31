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
    number: int | None
    request: ClipRequest
    until: float
    task: asyncio.Task | None = None
    finish: str | None = None
    pending: bool = False
    overdue: bool = False
    stopped: asyncio.Event = field(default_factory=asyncio.Event)

    @property
    def key(self):
        return self.play.episode, self.play.order

    def matches(self, control):
        return self.play.episode == control.episode and (isinstance(control, Close) or self.play.order == control.order)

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
        self.allocating = None
        self.full = False
        self.draining = False
        self.tasks = set()

    def spawn(self, coro):
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def submit(self, binding, value):
        received = monotonic()
        received_at = now()
        try:
            item = parse(value, binding.config["metric"] == "audio_request")
        except (ValueError, RecursionError):
            await self.emit(status(None, "rejected", "invalid"))
            return
        # Allocation can wait on SQLite while an earlier worker is free to send.
        # Inhibit matching jobs synchronously, before waiting to commit the control.
        if isinstance(item, Play):
            pending_at_receipt = self.adapter.pending
            remaining = (item.deadline - received_at).total_seconds()
            until = received + remaining if 0 < remaining <= 5 else received
        elif item.session == self.session and self is self.adapter.audio:
            for job in (self.active, self.replacement, self.allocating):
                if job and job.matches(item):
                    first = job.request.cancel_by is None
                    job.request.disarm()
                    if first and job.request.sent:
                        self.spawn(self.check_disarm(job))
        async with self.adapter._commands:
            if item.session != self.session or self.draining or self is not self.adapter.audio or not self.adapter.admitting:
                result = status(item, "rejected", "session")
            elif isinstance(item, Play):
                result = await self.admit(item, binding.id, until, pending_at_receipt)
            else:
                result = await self.cancel(item)
            self.check_capacity()
        await self.emit(result)

    async def check_disarm(self, job):
        # Leave a little room for the reader to report its own timeout. A
        # stalled writer must not hide uncertainty behind the same SQLite lock.
        remaining = job.request.cancel_by + 0.05 - asyncio.get_running_loop().time()
        done, _ = await asyncio.wait((job.task,), timeout=remaining)
        if not done and self.active is job:
            job.overdue = True
            result = status(job.play, "unknown", "storage", job.number, job.finish)
            self.latest[job.key] = result
            await self.adapter.notify_audio(result)
            await self.adapter.ready()

    def check_capacity(self):
        if self.full or self.allocating or len(self.closed) + len(self.cancelled) + len(self.seen) < LIMIT:
            return
        self.full = True
        self.spawn(self.rotate())

    async def rotate(self):
        # Capacity ends admission only. Existing plays and their scoped
        # controls retain the session until both workers have finished.
        await asyncio.gather(*(job.task for job in (self.active, self.replacement) if job))
        # A repeat still in preflight must beat the previous idle deadline.
        for timer in self.idle.values():
            timer.cancel()
        if self is self.adapter.audio and not self.draining and self.adapter._task:
            self.adapter.audio = Announcements(self.adapter)
            await self.adapter.ready()

    async def cancel(self, item: Cancel | Close):
        episode = item.episode
        closing = isinstance(item, Close)
        if closing:
            if not self.full:
                self.closed.add(episode)
            self.clear_idle(episode)
        else:
            key = episode, item.order
            if not self.full and key not in self.seen:
                self.cancelled.add(key)
        matched = None
        for job in (self.active, self.replacement):
            if job and job.matches(item):
                matched = job
                job.request.disarm()
                if job.pending and not job.overdue:
                    try:
                        await storage.effect(self.player, self.owner, job.number, "cancel_requested")
                    except Exception:  # noqa: BLE001
                        self.adapter.block()
                        return status(item, "unknown", "storage", job.number)
        if matched and not matched.stopped.is_set():
            if matched.overdue:
                return status(item, "unknown", "storage", matched.number)
            return status(item, "cancel_requested", number=matched.number)
        if closing:
            return status(item, "closed")
        # A terminal play has no worker. Keep its evidence and number, but
        # acknowledge the control under its own operation and timestamp.
        previous = self.latest.get(key)
        if previous:
            return status(item, previous["phase"], previous["reason"], previous["number"], previous["finish_by"])
        return status(item, "cancelled_before_load")

    async def admit(self, item, binding, until, pending_at_receipt):
        key = item.episode, item.order
        if key in self.seen:
            if self.seen[key] != item:
                return status(item, "rejected", "conflict")
            return self.latest[key]
        if self.full:
            return status(item, "rejected", "session_full")
        self.seen[key] = item
        previous = self.high.get(item.episode, 0)
        # An early targeted cancel never announced a new stage.
        if key not in self.cancelled:
            self.high[item.episode] = max(previous, item.order)
        reason = ""
        if item.episode in self.closed or key in self.cancelled:
            reason = "closed" if item.episode in self.closed else "cancelled"
        elif item.order <= previous:
            reason = "superseded"
        elif monotonic() >= until or now() >= item.deadline:
            reason = "expired"
        elif item.volume > self.adapter._cfg.volume_limit:
            reason = "volume"
        elif pending_at_receipt or self.adapter.pending:
            reason = "recovery"
        elif self.replacement or self.active and item.priority <= self.active.play.priority:
            reason = "busy"
        if reason:
            self.latest[key] = status(item, "busy" if reason == "busy" else "skipped", reason)
        else:
            job = Job(item, binding, None, ClipRequest(), until)
            self.allocating = job
            try:
                job.number = await storage.allocate(self.owner, item.model_dump_json())
            except Exception:  # noqa: BLE001 - a failed commit may have consumed the number
                self.adapter.block()
                self.latest[key] = status(item, "failed", "storage")
                return self.latest[key]
            finally:
                self.allocating = None
            old = self.active
            if old:
                self.replacement = job
            else:
                self.active = job
            self.latest[key] = status(item, "received", number=job.number)
            job.task = self.spawn(self.run(job, old))
        return self.latest[key]

    async def emit(self, result, *, finished=None):
        # Retain ownership through the last write. The disarm deadline can
        # still expose uncertainty while this waits, without reordering the
        # durable outcome and normal feedback for concurrent requests.
        try:
            await storage.outcome(self.owner, result)
        except Exception:  # noqa: BLE001
            self.adapter.block()
        finally:
            if finished:
                self.complete(finished)
                if result["phase"] in ("done", "done_without_active", "dismissed"):
                    self.adapter.refresh_due = True
                self.latest[finished.key] = result
        # Disarm can publish uncertainty while a numbered play update (or
        # its redelivery) waits for SQLite. Controls have their own receipts.
        if result["op"] == "play" and result["number"] is not None:
            key = result["episode"], result["order"]
            if self.latest[key] is not result:
                return
        try:
            await self.adapter.notify_audio(result)
        finally:
            self.adapter.refresh_after_clip()
        await self.adapter.ready()

    def clear_idle(self, episode):
        timer = self.idle.pop(episode, None)
        if timer:
            timer.cancel()

    def expire(self, episode):
        self.idle.pop(episode, None)
        self.closed.add(episode)
        self.check_capacity()

    async def eligible(self, job, media, *, initial=False):
        if refusal := job.refusal(media):
            return refusal
        with self.adapter.player_check(job.number):
            state = await self.adapter.initial_state() if initial else await self.adapter._read()
        if state["mute"]:
            return self.adapter.refuse(job.number, "muted")
        if state["group_members"] != self.player:
            return self.adapter.refuse(job.number, "grouped")
        return self.refusal(job, media)

    def refusal(self, job, media):
        timer = self.idle.get(job.play.episode)
        if job.play.episode in self.closed or timer and timer.when() <= asyncio.get_running_loop().time():
            return "closed"
        if self.adapter.pending or self.draining or self is not self.adapter.audio or not self.adapter.admitting:
            return "recovery"
        return job.refusal(media)

    async def dispatch(self, job, old):
        item = job.play
        async with asyncio.timeout_at(job.until - monotonic() + asyncio.get_running_loop().time()):
            media = await audio.resolve(item.media_id, self.player)
            if refusal := await self.eligible(job, media, initial=True):
                return refusal
            if old:
                async with self.adapter._client(job.number) as (_, capability):
                    if capability != "supported":
                        return self.adapter.refuse(job.number, capability)
                if refusal := await self.eligible(job, media):
                    return refusal
                old.request.cancel.set()
                await old.stopped.wait()
                if refusal := await self.eligible(job, media):
                    return refusal
                self.active = job
                self.replacement = None
        async with self.adapter._client(job.number) as (client, capability):
            if capability != "supported":
                return self.adapter.refuse(job.number, "capability_" + capability)

            async def before_load():
                if refusal := await self.eligible(job, media):
                    return refusal
                try:
                    await storage.begin(self.owner, self.player, job.binding, job.number, item.model_dump_json(), item.start_by)
                except Exception:  # noqa: BLE001 - an ambiguous reservation must fence the player
                    self.adapter.block()
                    return "storage"
                job.pending = True
                return await self.eligible(job, media)

            def final_check():
                if refusal := self.refusal(job, media):
                    return refusal
                self.clear_idle(item.episode)
                return None

            # The durable loading reservation already fences this player. Keep
            # the single socket reader independent of later SQLite writes. At
            # most four updates (ID, ACTIVE, cancel, reply) run in frame order.
            ordered = asyncio.Lock()

            async def progress(phase, clip):
                async with ordered:
                    if clip:
                        await storage.effect(self.player, self.owner, job.number, "owned" if phase == "accepted" else phase, clip)
                    if phase != "cancelling" and not job.overdue:
                        update = status(job.play, phase, number=job.number, finish=job.finish)
                        self.latest[job.key] = update
                        await self.emit(update)

            def record(phase, clip=None):
                updates.create_task(progress(phase, clip))

            timeout = media.duration + 5
            job.finish = (item.deadline + timedelta(seconds=timeout)).isoformat()
            async with asyncio.TaskGroup() as updates:
                return await job.request.play(
                    client,
                    self.player,
                    media.url,
                    item.volume,
                    before_load=before_load,
                    final_check=final_check,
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
            result = job.request.failure if job.request.sent else self.adapter.refuse(job.number, "unavailable")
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
            if unknown:
                phase, reason = "unknown", result
            elif result in ("done", "done_without_active", "dismissed", "interrupted", "rejected", "cancelled_before_load"):
                phase, reason = result, ""
            else:
                phase, reason = ("failed" if result in ("error", "storage") else "skipped"), result
            await self.emit(status(job.play, phase, reason, job.number, job.finish), finished=job)

    def complete(self, job):
        if self.active is job:
            self.active = None
        if self.replacement is job:
            self.replacement = None
        job.stopped.set()
        if job.request.sent and job.play.episode not in self.closed and not self.draining and not self.full:
            self.clear_idle(job.play.episode)
            self.idle[job.play.episode] = asyncio.get_running_loop().call_later(IDLE, self.expire, job.play.episode)

    def inhibit(self):
        self.draining = True
        for timer in self.idle.values():
            timer.cancel()
        for job in (self.replacement, self.active, self.allocating):
            if job:
                job.request.disarm()

    async def stop(self):
        self.inhibit()
        tasks = self.tasks - {asyncio.current_task()}
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=2.8)
            for task in pending:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
