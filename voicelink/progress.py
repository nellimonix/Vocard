import asyncio
import math
import os
import time
from collections import OrderedDict
from dataclasses import dataclass

from pymongo import ReturnDocument

from . import metrics



class RestBudget:
    def __init__(self, rate, collection=None):
        if not math.isfinite(rate) or not 0 < rate <= 30:
            raise ValueError("VOCARD_PROGRESS_RATE must be between 0 and 30")
        self.spacing = math.ceil(1350 / rate)
        self.collection = collection
        self.next_at = 0.0
        self.lock = asyncio.Lock()

    async def wait(self):
        if self.collection is None:
            async with self.lock:
                while (delay := self.next_at - time.monotonic()) > 0:
                    await asyncio.sleep(delay)
                self.next_at = time.monotonic() + self.spacing / 1000
            return
        async with asyncio.timeout(2):
            ticket = await self.collection.find_one_and_update(
                {"_id": "controller"},
                [
                    {"$set": {"now": "$$NOW", "slot": {"$max": ["$$NOW", "$next"]}}},
                    {"$set": {"next": {"$add": ["$slot", self.spacing]}}},
                ],
                upsert=True, return_document=ReturnDocument.AFTER,
            )
        await asyncio.sleep(max(0.0, (ticket["slot"] - ticket["now"]).total_seconds()))

    async def block(self, seconds):
        if not math.isfinite(seconds) or seconds <= 0:
            return
        if self.collection is None:
            self.next_at = max(self.next_at, time.monotonic() + seconds)
            return
        try:
            async with asyncio.timeout(1):
                await self.collection.update_one(
                    {"_id": "controller"},
                    [{"$set": {"next": {"$max": ["$next", {"$add": ["$$NOW", math.ceil(seconds * 1000)]}]}}}],
                    upsert=True,
                )
        except Exception:
            metrics.controller_operations.labels("budget_block_failed").inc()


@dataclass
class Update:
    player: object
    message: object
    view: object
    generation: int
    queued_at: float


class ProgressScheduler:
    def __init__(self, collection=None):
        self.rate = float(os.getenv("VOCARD_PROGRESS_RATE", "20"))
        self.budget = RestBudget(self.rate, collection)
        self.capacity = int(os.getenv("VOCARD_PROGRESS_QUEUE", "2000"))
        if self.capacity < 1:
            raise ValueError("VOCARD_PROGRESS_QUEUE must be positive")
        self.pending = OrderedDict()
        self.inflight = set()
        self.wake = asyncio.Event()
        self.closed = False
        self.task = asyncio.create_task(self.run())

    def submit(self, player, message, view):
        if self.closed:
            return
        now = time.monotonic()
        metrics.controller_operations.labels("scheduled").inc()
        if previous := self.pending.get(message.id):
            now = previous.queued_at
            metrics.controller_operations.labels("coalesced").inc()
        elif len(self.pending) >= self.capacity:
            metrics.controller_operations.labels("queue_full").inc()
            return
        self.pending[message.id] = Update(player, message, view, player._progress_generation, now)
        self.observe_queue()
        self.wake.set()

    def observe_queue(self):
        metrics.controller_queue.set(len(self.pending))
        oldest = next(iter(self.pending.values()), None)
        metrics.controller_age.set(time.monotonic() - oldest.queued_at if oldest else 0)

    def discard(self, player):
        message = player.controller
        if message and (update := self.pending.get(message.id)) and update.player is player:
            self.pending.pop(message.id)
            metrics.controller_operations.labels("stale").inc()
            self.observe_queue()

    def interval(self, active_players):
        return max(10.0, active_players / self.rate * 1.25, len(self.pending) / self.rate * 1.25)

    async def run(self):
        next_at = 0.0
        while True:
            await self.wake.wait()
            await asyncio.sleep(max(0, next_at - time.monotonic()))
            self.observe_queue()
            if not self.pending or len(self.inflight) >= 8:
                self.wake.clear()
                continue
            _, update = self.pending.popitem(last=False)
            self.observe_queue()
            player = update.player
            if not player.progress_is_current(update.message, update.view, update.generation):
                metrics.controller_operations.labels("stale").inc()
                continue
            if task := player._progress_edit_task:
                if not task.done():
                    metrics.controller_operations.labels("coalesced").inc()
                    continue
            next_at = time.monotonic() + self.budget.spacing / 1000
            task = asyncio.create_task(self.send(update))
            self.inflight.add(task)
            player._progress_edit_task = task
            task.add_done_callback(self.finished)

    async def send(self, update):
        player = update.player
        view = update.view
        if not player.progress_is_current(update.message, view, update.generation):
            metrics.controller_operations.labels("stale").inc()
            return
        token = metrics.background_budget.set((
            self.budget,
            lambda: player.progress_is_current(update.message, view, update.generation),
        ))
        try:
            await player._edit_controller_progress(update.message, view, view.progress_text(view.track, player._last_position))
        finally:
            metrics.background_budget.reset(token)

    def finished(self, task):
        self.inflight.discard(task)
        if not task.cancelled() and task.exception():
            metrics.controller_operations.labels("failed").inc()
        self.wake.set()

    async def close(self):
        self.closed = True
        self.pending.clear()
        self.observe_queue()
        tasks = [self.task, *self.inflight]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
