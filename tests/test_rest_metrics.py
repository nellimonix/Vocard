import asyncio
import json
import unittest
from unittest.mock import patch

from aiohttp import web
from discord.http import HTTPClient, Route

from voicelink import metrics


class DiscordRestMetricsTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_retry_counts_two_attempts_and_one_logical_operation(self):
        calls = 0

        async def handler(request):
            def response(data, status=200, headers=None):
                return web.Response(body=json.dumps(data).encode(), status=status,
                                    headers={"Content-Type": "application/json", **(headers or {})})
            nonlocal calls
            if request.path == "/users/@me":
                return response({"id": "1"})
            calls += 1
            if calls == 1:
                return response(
                    {"retry_after": .01, "global": False}, 429,
                    {"Via": "mock", "Retry-After": "0.01", "X-RateLimit-Scope": "shared"},
                )
            return response({"id": "451234"})

        app = web.Application()
        app.router.add_route("*", "/{path:.*}", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = runner.addresses[0][1]
        client = HTTPClient(asyncio.get_running_loop(), http_trace=metrics.discord_trace())
        self.addAsyncCleanup(client.close)
        client.request = metrics.wrap_rest(client.request)
        path = "/channels/{channel_id}/messages/{message_id}"
        labels = {"method": "PATCH", "route": path}

        def sample(name, **extra):
            return metrics.registry.get_sample_value("vocard_discord_rest_" + name, labels | extra) or 0

        before = [sample("operations_total", status="200"), sample("attempts_total", status="429")]
        with patch.object(Route, "BASE", f"http://127.0.0.1:{port}"):
            await client.static_login("mock-token")
            route = Route("PATCH", path, channel_id=1234, message_id=451234)
            self.assertEqual(await client.request(route), {"id": "451234"})
        self.assertEqual(calls, 2)
        self.assertEqual(sample("operations_total", status="200") - before[0], 1)
        self.assertEqual(sample("attempts_total", status="429") - before[1], 1)
        self.assertGreater(sample("wait_seconds_count", stage="retry"), 0)
        self.assertGreater(sample("rate_limits_total", scope="shared"), 0)
