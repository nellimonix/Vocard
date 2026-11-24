import asyncio
import hashlib
import math
import os
import time
from collections import deque
from datetime import timezone

from .exceptions import NoNodesAvailable


class NodeBalancer:
    def __init__(self, collection=None):
        self.collection = collection
        self.max_players = positive("VOCARD_NODE_MAX_PLAYERS", 300)
        self.max_cpu = positive("VOCARD_NODE_MAX_CPU", .95)
        self.max_memory = positive("VOCARD_NODE_MAX_MEMORY", .94)
        self.max_latency = positive("VOCARD_NODE_MAX_REST_SECONDS", 2)
        self.max_deficit = positive("VOCARD_NODE_MAX_FRAME_DEFICIT", .3)
        self.max_age = positive("VOCARD_NODE_STATS_MAX_AGE", 90)
        self.reservation_seconds = 8
        self.reservations = {}
        self.reservation_lock = asyncio.Lock()

    def choose(self, nodes, *, source=None, exclude=None, pending=None):
        choices = []
        for node in nodes:
            if node is exclude or not node.is_connected or not node._available or not node._session_id:
                continue
            if source and not node.supports(source):
                continue
            if not node.stats or time.monotonic() - node.stats_received_at > self.max_age:
                continue
            reserved = pending.get(node._identifier, 0) if pending is not None else self.pending(node._identifier)
            load = self.score(node, reserved)
            if load is not None:
                choices.append((load, node._identifier, node))
        if not choices:
            raise NoNodesAvailable("There are no nodes available.")
        return min(choices)[2]

    def score(self, node, reserved):
        stats = node.stats
        playing = stats.players_active + reserved
        total = stats.players_total + reserved
        cpu = node.load_cpu
        memory = stats.used / max(1, stats.reservable or stats.allocated)
        latency = node.load_latency
        deficit = node.load_deficit
        if (total >= self.max_players or cpu >= self.max_cpu or memory >= self.max_memory
                or latency >= self.max_latency or deficit >= self.max_deficit):
            return None
        return (
            total / self.max_players * .25 + playing / self.max_players * .75
            + cpu * .55 + memory * .2 + latency / self.max_latency * .2
            + deficit / self.max_deficit * .35
        )

    def pending(self, identifier):
        now = time.monotonic()
        slots = self.reservations.setdefault(identifier, deque())
        while slots and slots[0] <= now:
            slots.popleft()
        return len(slots)

    async def reserve(self, nodes, *, source=None, exclude=None):
        if self.collection is None:
            node = self.choose(nodes, source=source, exclude=exclude)
            self.reservations[node._identifier].append(time.monotonic() + self.reservation_seconds)
            return node

        async with asyncio.timeout(5), self.reservation_lock:
            return await self.reserve_shared(nodes, source=source, exclude=exclude)

    async def reserve_shared(self, nodes, *, source, exclude):
        keys = {node._identifier: hashlib.sha256(node._identifier.encode()).hexdigest() for node in nodes}
        await self.collection.update_one({"_id": "nodes"}, {"$setOnInsert": {"revision": 0}}, upsert=True)
        for _ in range(32):
            document = await self.collection.find_one({"_id": "nodes"})
            now = time.time()
            slots = document.get("slots", {})
            pending = {
                identifier: item["count"] for identifier, key in keys.items()
                if (item := slots.get(key)) and item["until"].replace(tzinfo=timezone.utc).timestamp() > now
            }
            node = self.choose(nodes, source=source, exclude=exclude, pending=pending)
            key = f"slots.{keys[node._identifier]}"
            expires = {"$add": ["$$NOW", self.reservation_seconds * 1000]}
            expired = {"$lte": [{"$ifNull": [f"${key}.until", "$$NOW"]}, "$$NOW"]}
            result = await self.collection.update_one(
                {"_id": "nodes", "revision": document["revision"]},
                [{"$set": {
                    "revision": {"$add": ["$revision", 1]},
                    key: {
                        "count": {"$cond": [expired, 1, {"$add": [f"${key}.count", 1]}]},
                        "until": {"$cond": [expired, expires, f"${key}.until"]},
                    },
                }}],
            )
            if result.matched_count:
                return node
            await asyncio.sleep(.01)
        raise NoNodesAvailable("There are no nodes available.")


def positive(name, default):
    value = float(os.getenv(name, str(default)))
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be positive")
    return value
