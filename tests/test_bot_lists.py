import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import _bootstrap
import discord
from discord.ext import commands
from pymongo.errors import DuplicateKeyError

from voicelink import Config
from voicelink.bot_lists import BotListStats, ENDPOINTS, totals
from voicelink.shards import ShardPlan


class BotListTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.bot = SimpleNamespace(
            user=SimpleNamespace(id=42), guilds=range(14000), shard_count=14, shard_ids=None,
            gateway_coordinator=None, readiness=AsyncMock(return_value={"ready": True}),
            voice_clients=[SimpleNamespace(is_connected=value) for value in (True, False, True)],
        )
        self.collection = MagicMock()
        self.collection.update_one = AsyncMock()
        self.collection.replace_one = AsyncMock()
        self.collection.delete_one = AsyncMock()
        self.rows = AsyncMock(return_value=[])
        self.collection.find.return_value.to_list = self.rows
        self.db = {"BotListStats_42": self.collection}
        self.settings = {"application_id": "42", **{site: f"key-{site}" for site in ENDPOINTS}}
        self.stats = BotListStats(self.settings)
        client = self.enterContext(patch("voicelink.bot_lists.aiohttp.ClientSession"))
        self.post = MagicMock()
        client.return_value.__aenter__.return_value.post = self.post
        self.response = self.post.return_value.__aenter__.return_value
        self.response.status = 200
        self.response.content_length = 17
        self.response.headers = {}
        self.response.json = AsyncMock(return_value={"success": True})
        self.enterContext(patch("voicelink.bot_lists.time.time", return_value=100000))

    async def test_only_aggregate_counts_and_site_credentials(self):
        await self.stats.update(self.bot, self.db)
        expected = {
            "boticord": {"servers": 14000, "shards": 14},
            "sdc": {"servers": 14000, "shards": 14},
            "discordbotlist": {"guilds": 14000, "voice_connections": 2},
            "discords": {"server_count": 14000},
            "discord_bots_gg": {"guildCount": 14000, "shardCount": 14},
            "topgg": {"server_count": 14000, "shard_count": 14},
            "ondiscord": {"guildCount": 14000},
        }
        self.assertEqual(self.post.call_count, len(expected))
        for site, body in expected.items():
            token = "SDC key-sdc" if site == "sdc" else f"key-{site}"
            self.post.assert_any_call(ENDPOINTS[site].format(42), json=body,
                                      headers={"Authorization": token}, allow_redirects=False)
        self.assertEqual(self.next_attempt(), 186400)

    def next_attempt(self):
        return self.collection.update_one.await_args.args[1]["$set"]["next"]

    async def test_topgg_accepts_empty_200_with_or_without_content_length(self):
        stats = BotListStats({"application_id": "42", "topgg": "legacy-key"})
        self.response.read = AsyncMock(return_value=b"")
        for length in (0, None):
            with self.subTest(length=length):
                self.response.content_length = length
                self.post.reset_mock()
                await stats.update(self.bot, self.db)
                self.post.assert_called_once_with(
                    "https://top.gg/api/bots/42/stats",
                    headers={"Authorization": "legacy-key"}, allow_redirects=False,
                    json={"server_count": 14000, "shard_count": 14},
                )
                self.response.json.assert_not_awaited()
                self.assertEqual(self.next_attempt(), 186400)

    async def test_topgg_respects_existing_schedule_and_retries_rejections(self):
        stats = BotListStats({"application_id": 42, "topgg": "legacy-key"})
        self.rows.return_value = [{"_id": "topgg"}]
        await stats.update(self.bot, self.db)
        self.post.assert_not_called()
        self.rows.return_value = []
        self.response.status = 429
        self.response.headers = {"Retry-After": "2400"}
        await stats.update(self.bot, self.db)
        self.assertEqual(self.next_attempt(), 102400)

    async def test_task_starts_only_when_configured_and_stops_on_reload(self):
        bot = commands.Bot(command_prefix="!", intents=discord.Intents.none())
        async with bot:
            with patch.object(Config(), "bot_list_stats", self.settings):
                await bot.load_extension("cogs.task")
                previous = bot.get_cog("Task").publish_stats
                self.assertTrue(previous.is_running())
            await bot.reload_extension("cogs.task")
            await asyncio.sleep(0)
            self.assertFalse(previous.is_running())
            self.assertFalse(bot.get_cog("Task").publish_stats.is_running())

    async def test_task_reload_reads_stats_with_pre_upgrade_config(self):
        bot = commands.Bot(command_prefix="!", intents=discord.Intents.none())
        async with bot:
            await bot.load_extension("cogs.task")
            with patch.object(Config(), "bot_list_stats"), \
                    patch("function.open_json", return_value={"bot_list_stats": self.settings}) as read:
                del Config().bot_list_stats
                await bot.reload_extension("cogs.task")
                read.assert_called_once_with("settings.json")
                task = bot.get_cog("Task")
                self.assertEqual(set(task.bot_lists.tokens), set(ENDPOINTS))
                self.assertTrue(task.publish_stats.is_running())

    async def test_disabled_wrong_bot_not_ready_and_incomplete_counts(self):
        for config in ({}, {"application_id": 42, "sdc": " "}, {"application_id": 43, "sdc": "key"}):
            await BotListStats(config).update(self.bot, self.db)
        self.bot.readiness.return_value = {"ready": False}
        await self.stats.update(self.bot, self.db)
        self.bot.readiness.return_value = {"ready": True}
        self.bot.shard_ids = [0, 1]
        await self.stats.update(self.bot, self.db)
        self.bot.shard_ids = None
        self.bot.guilds = []
        await self.stats.update(self.bot, self.db)
        self.post.assert_not_called()

    async def test_discord_credentials_cannot_be_used_as_catalog_keys(self):
        settings = {"application_id": 42, "sdc": "SDC discord-secret", "boticord": "discord-secret"}
        await BotListStats(settings, discord_token="discord-secret").update(self.bot, self.db)
        self.post.assert_not_called()

    async def test_existing_schedule_and_concurrent_claim(self):
        self.rows.return_value = [{"_id": site} for site in ENDPOINTS if site != "sdc"]
        self.collection.update_one.side_effect = DuplicateKeyError("busy")
        await self.stats.update(self.bot, self.db)
        self.collection.update_one.assert_awaited_once()
        self.assertEqual(self.collection.update_one.await_args.args[0], {"_id": "sdc", "next": {"$lte": 100000}})
        self.post.assert_not_called()

    async def test_timeout_does_not_expose_keys_or_block_next_site(self):
        self.post.side_effect = [TimeoutError("key-boticord"), self.post.return_value]
        stats = BotListStats({"application_id": 42, "boticord": "key-boticord", "sdc": "SDC x"})
        with self.assertLogs("vocard.bot_lists", level="WARNING") as captured:
            await stats.update(self.bot, self.db)
        self.assertNotIn("key-boticord", str(captured.output))
        self.assertEqual(self.post.call_args.kwargs["headers"]["Authorization"], "SDC x")
        self.assertEqual(self.next_attempt(), 186400)

    async def test_backoff_redirect_and_no_content(self):
        stats = BotListStats({"application_id": 42, "ondiscord": "key"})
        for status, delay in [(401, 21600), (302, 900), (429, 3600), (500, 900), (204, 86400)]:
            self.response.status = status
            self.response.headers = {"Retry-After": "3600"} if status == 429 else {}
            await stats.update(self.bot, self.db)
            self.assertEqual(self.next_attempt(), 100000 + delay)
        self.response.json.assert_not_awaited()

    async def test_unsuccessful_json_is_not_a_daily_success(self):
        self.response.json.return_value = {"status": False}
        await BotListStats({"application_id": 42, "sdc": "key"}).update(self.bot, self.db)
        self.assertEqual(self.next_attempt(), 100900)

    async def test_only_leader_sums_matching_recent_groups(self):
        plan = ShardPlan(3, {"left": (0, 2), "right": (1,)})
        leases = SimpleNamespace(find_one=AsyncMock(return_value=None))
        coordinator = SimpleNamespace(plan=plan, group="right", group_ids=(1,), owner="owner", collection=leases)
        self.bot.gateway_coordinator = coordinator
        self.assertIsNone(await totals(self.bot, self.collection, 1000))
        self.collection.find.assert_not_called()
        coordinator.group, coordinator.group_ids = "left", (0, 2)
        self.rows.return_value = [{"_id": "group:left", "shards": [0, 2], "guilds": 87, "voices": 3, "owner": "owner"}]
        self.assertIsNone(await totals(self.bot, self.collection, 1000))
        selector = self.collection.find.call_args.args[0]
        self.assertEqual(selector["at"], {"$gte": 640})
        self.assertEqual(selector["count"], 3)
        self.rows.return_value.append({"_id": "group:right", "shards": [2], "guilds": 5, "voices": 1, "owner": "peer"})
        self.assertIsNone(await totals(self.bot, self.collection, 1000))
        self.rows.return_value[1]["shards"] = [1]
        self.assertIsNone(await totals(self.bot, self.collection, 1000))
        self.assertEqual(leases.find_one.await_args.args[0]["leases.1.owner"], "peer")
        leases.find_one.return_value = {"_id": "shards"}
        self.assertEqual(await totals(self.bot, self.collection, 1000), (92, 4))
        self.bot.readiness.return_value = {"ready": False}
        self.assertIsNone(await totals(self.bot, self.collection, 1000))
        self.collection.delete_one.assert_awaited_once_with({"_id": "group:left", "owner": "owner"})
