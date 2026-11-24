import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from voicelink.shards import GatewayCoordinator, ShardPlan, startup_timeout


class ShardPlanTests(unittest.TestCase):
    def test_requires_nonoverlapping_complete_assignment(self):
        with tempfile.TemporaryDirectory() as directory:
            plan_file = Path(directory) / "plan.json"
            for groups in ({"a": [0, 1], "b": [1]}, {"a": [0]}, {"a": [0, 2]}, {"a": [0, True]}):
                plan_file.write_text(json.dumps({"shard_count": 2, "groups": groups}))
                with self.assertRaises(ValueError):
                    ShardPlan.read(plan_file)
            plan_file.write_text(json.dumps({"shard_count": 2, "groups": {"a": [0], "b": [1]}}))
            self.assertEqual(ShardPlan.read(plan_file).groups, {"a": (0,), "b": (1,)})

    def test_startup_timeout_covers_cold_identify_floor_and_reserve(self):
        self.assertGreater(startup_timeout(29, 120), 29 * 5 + 120)
        self.assertLess(startup_timeout(3, 30), startup_timeout(29, 30))


class GatewayCoordinatorTests(unittest.IsolatedAsyncioTestCase):
    def gateway(self, recommended=2):
        info = {"remaining": 900, "total": 1000, "reset_after": 60000, "max_concurrency": 2}
        return SimpleNamespace(get_bot_gateway=AsyncMock(return_value=(recommended, "wss://example.org", info)))

    async def test_validates_against_fresh_discord_recommendation(self):
        plan = ShardPlan(2, {"a": (0,), "b": (1,)})
        coordinator = GatewayCoordinator(None, self.gateway(recommended=3), plan, "a", AsyncMock())
        with self.assertRaisesRegex(RuntimeError, "Discord recommendation"):
            await coordinator.start()

    async def test_identify_uses_global_count_and_shard_bucket(self):
        plan = ShardPlan(4, {"a": (0, 3), "b": (1, 2)})
        collection = SimpleNamespace(find_one_and_update=AsyncMock(return_value={"remaining": 899}))
        coordinator = GatewayCoordinator(collection, self.gateway(), plan, "a", AsyncMock())
        await coordinator.refresh_limits()
        coordinator.lease_deadline = time.monotonic() + 30
        await coordinator.identify(3)
        selector, pipeline = collection.find_one_and_update.await_args.args
        values = pipeline[0]["$set"]
        self.assertEqual(selector["remaining"], {"$gt": 0})
        self.assertEqual(values["remaining"], {"$subtract": ["$remaining", 1]})
        self.assertEqual(values["buckets.1"], {"$add": ["$$NOW", 5250]})
        coordinator.lease_deadline = 0
        with self.assertRaisesRegex(RuntimeError, "lost its shard lease"):
            await coordinator.identify(0)
