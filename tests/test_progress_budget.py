import asyncio
import os
import time
import unittest
from bisect import bisect_left
from types import SimpleNamespace
from unittest.mock import patch

import aiohttp
from aiohttp import web

from voicelink.metrics import discord_trace
from voicelink.progress import ProgressScheduler, RestBudget


class ProgressBudgetTests(unittest.IsolatedAsyncioTestCase):
    async def test_global_cooldown_delays_background_attempts(self):
        budget = RestBudget(20)
        started = time.monotonic()
        await budget.block(.04)
        await budget.wait()
        self.assertGreaterEqual(time.monotonic() - started, .039)

    async def test_coalesces_updates_and_reserves_capacity_for_foreground(self):
        count = 500 if os.getenv("VOCARD_TEST_LOAD") == "1" else 25
        arrivals = []
        contents = {}

        async def handler(request):
            if request.path == "/foreground":
                return web.Response()
            arrivals.append(time.monotonic())
            contents[int(request.match_info["message"])] = await request.text()
            return web.Response()

        app = web.Application()
        app.router.add_post("/foreground", handler)
        app.router.add_patch("/messages/{message}", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        base = f"http://127.0.0.1:{runner.addresses[0][1]}"
        session = aiohttp.ClientSession(trace_configs=[discord_trace()])
        self.addAsyncCleanup(session.close)

        with patch.dict(os.environ, {"VOCARD_PROGRESS_RATE": "20", "VOCARD_PROGRESS_QUEUE": str(count)}):
            scheduler = ProgressScheduler()
        self.addAsyncCleanup(scheduler.close)
        view = SimpleNamespace(track=None, progress_text=lambda _, position: str(position))

        def create(index):
            message = SimpleNamespace(id=index)
            player = SimpleNamespace(_progress_edit_task=None, _progress_generation=0, _last_position=10)

            async def edit(message, view, content):
                async with session.patch(f"{base}/messages/{message.id}", data=content) as response:
                    response.raise_for_status()

            player._edit_controller_progress = edit
            player.progress_is_current = lambda _message, _view, generation: generation == player._progress_generation
            player.controller = message
            return player

        for index in range(count):
            player = create(index)
            scheduler.submit(player, player.controller, view)
            player._last_position = 20
            scheduler.submit(player, player.controller, view)
        self.assertEqual(len(scheduler.pending), count)
        stale = scheduler.pending[0].player
        stale._progress_generation += 1

        started = time.monotonic()
        async with session.post(f"{base}/foreground") as response:
            response.raise_for_status()
        foreground_seconds = time.monotonic() - started
        self.assertLess(foreground_seconds, .25)

        async with asyncio.timeout(count / 13 + 10):
            while len(contents) < count - 1:
                await asyncio.sleep(.05)
        self.assertNotIn(0, contents)
        self.assertEqual(set(contents.values()), {"20"})
        peak = max(index + 1 - bisect_left(arrivals, timestamp - 1) for index, timestamp in enumerate(arrivals))
        if count == 500:
            print(f"progress_load players={count} edits={len(contents)} queue_max={count} "
                  f"peak_edits_1s={peak} sustained_edits_per_second={len(contents) / (arrivals[-1] - started):.2f} "
                  f"foreground_ms={foreground_seconds * 1000:.1f}")
        self.assertLessEqual(peak, 20)
