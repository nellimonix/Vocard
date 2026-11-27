import asyncio
import json
import logging
import os
import time
from dataclasses import dataclass
from datetime import timezone
from pathlib import Path
from uuid import uuid4

from pymongo import ReturnDocument

from . import metrics

log = logging.getLogger("vocard.gateway")


@dataclass(frozen=True)
class ShardPlan:
    count: int
    groups: dict

    @classmethod
    def read(cls, path):
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        count, groups = data["shard_count"], data["groups"]
        if type(count) is not int or count < 1 or not isinstance(groups, dict) or not groups:
            raise ValueError("Invalid shard plan")
        if any(not isinstance(ids, list) or not ids for ids in groups.values()):
            raise ValueError("Shard groups must have at least one shard")
        flat = [shard for ids in groups.values() for shard in ids]
        if any(type(shard) is not int for shard in flat) or sorted(flat) != list(range(count)):
            raise ValueError("Shard groups must cover all shards exactly once")
        return cls(count, {group: tuple(sorted(ids)) for group, ids in groups.items()})


class GatewayCoordinator:
    lease_seconds = 45
    identify_spacing_ms = 5250

    def __init__(self, collection, http, plan, group, disconnected):
        self.collection = collection
        self.http = http
        self.plan = plan
        self.group = group
        self.group_ids = plan.groups[group]
        self.disconnected = disconnected
        self.owner = uuid4().hex
        self.limit = None
        self.gateway = None
        self.lease_deadline = 0
        self.task = None
        self.identify_lock = asyncio.Lock()
        self.baseline = float(os.getenv("VOCARD_MEASURED_STARTUP_SECONDS", "30"))

    @property
    def startup_timeout(self):
        return startup_timeout(len(self.group_ids), self.baseline, self.identify_spacing_ms)

    @property
    def owns_group(self):
        return time.monotonic() < self.lease_deadline

    async def start(self):
        await self.refresh_limits()
        if self.limit["remaining"] < len(self.group_ids):
            raise RuntimeError("Insufficient Discord session starts for the shard group")
        await self.collection.update_one({"_id": "shards"}, {"$setOnInsert": {"leases": {}}}, upsert=True)
        clauses = []
        for shard in self.group_ids:
            path = f"leases.{shard}"
            clauses.append({"$lte": [{"$ifNull": [f"${path}.expires_at", "$$NOW"]}, "$$NOW"]})
        active_lease = {"$gt": ["$$entry.v.expires_at", "$$NOW"]}
        clauses.append({"$eq": [
            {"$size": {"$filter": {
                "input": {"$objectToArray": "$leases"}, "as": "entry",
                "cond": {"$and": [active_lease, {"$ne": ["$$entry.v.shard_count", self.plan.count]}]},
            }}}, 0,
        ]})
        if not await self.write_lease({"_id": "shards", "$expr": {"$and": clauses}}):
            raise RuntimeError("Shard plan conflicts with running shard leases")
        self.task = asyncio.create_task(self.renew_lease())

    async def write_lease(self, selector):
        started = time.monotonic()
        values = {
            f"leases.{shard}": {
                "owner": self.owner, "shard_count": self.plan.count,
                "expires_at": {"$add": ["$$NOW", 1000 * self.lease_seconds]},
            }
            for shard in self.group_ids
        }
        async with asyncio.timeout(4):
            result = await self.collection.update_one(selector, [{"$set": values}])
        if result.matched_count:
            self.lease_deadline = started + self.lease_seconds
            return True
        return False

    def owner_selector(self):
        return {"_id": "shards", **{
            f"leases.{shard}.owner": self.owner for shard in self.group_ids
        }}

    async def renew_lease(self):
        while True:
            await asyncio.sleep(10)
            try:
                owner = self.owner_selector()
                owner["$expr"] = {"$and": [
                    {"$gt": [f"$leases.{shard}.expires_at", "$$NOW"]} for shard in self.group_ids
                ]}
                if not self.owns_group or not await self.write_lease(owner):
                    break
            except Exception as error:
                log.warning("shard_lease_renew_failed error=%s", type(error).__name__)
                if not self.owns_group:
                    break
        self.lease_deadline = 0
        asyncio.create_task(self.disconnected())

    async def stop(self):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
        try:
            async with asyncio.timeout(4):
                await self.collection.update_one(
                    self.owner_selector(), {"$unset": {f"leases.{shard}": "" for shard in self.group_ids}},
                )
        except Exception as error:
            log.warning("shard_lease_release_failed error=%s", type(error).__name__)

    async def refresh_limits(self):
        recommended, gateway, limit = await self.http.get_bot_gateway()
        if self.plan.count < recommended:
            raise RuntimeError(f"Configured shard count is below the Discord recommendation ({recommended})")
        self.gateway, self.limit = gateway, limit
        reset_after = limit["reset_after"] or 86400000
        new_window = {"$lte": [{"$ifNull": ["$reset", "$$NOW"]}, "$$NOW"]}
        async with asyncio.timeout(4):
            doc = await self.collection.find_one_and_update(
                {"_id": "identify"},
                [{"$set": {
                    "reset": {"$cond": [new_window, {"$add": ["$$NOW", reset_after]}, "$reset"]},
                    "remaining": {"$cond": [new_window, limit["remaining"], {"$min": ["$remaining", limit["remaining"]]}]},
                }}],
                upsert=True, return_document=ReturnDocument.AFTER,
            )
        metrics.session_remaining.set(doc["remaining"])
        log.info("discord_gateway_limits shards=%s concurrency=%s remaining=%s",
                 recommended, limit["max_concurrency"], doc["remaining"])

    async def identify(self, shard_id):
        async with self.identify_lock:
            while self.owns_group:
                bucket = f"buckets.{shard_id % self.limit['max_concurrency']}"
                async with asyncio.timeout(4):
                    permit = await self.collection.find_one_and_update(
                        {"_id": "identify", "remaining": {"$gt": 0}, "$expr": {"$and": [
                            {"$gt": ["$reset", "$$NOW"]},
                            {"$lte": [{"$ifNull": [f"${bucket}", "$$NOW"]}, "$$NOW"]},
                        ]}},
                        [{"$set": {
                            "remaining": {"$subtract": ["$remaining", 1]},
                            bucket: {"$add": ["$$NOW", self.identify_spacing_ms]},
                        }}], return_document=ReturnDocument.AFTER,
                    )
                    if permit:
                        metrics.session_remaining.set(permit["remaining"])
                        return
                    status = await self.collection.find_one({"_id": "identify"}, {"remaining": 1, "reset": 1})
                reset_at = status["reset"].replace(tzinfo=timezone.utc).timestamp()
                if reset_at <= time.time():
                    await self.refresh_limits()
                elif status["remaining"] == 0:
                    await asyncio.sleep(min(30, max(1, reset_at - time.time())))
                else:
                    await asyncio.sleep(.35)
            raise RuntimeError("Process lost its shard lease before IDENTIFY")


def startup_timeout(shards, baseline, identify_spacing_ms=5250):
    return int(max(60, baseline * 1.5) + shards * identify_spacing_ms / 1000 + 60)
