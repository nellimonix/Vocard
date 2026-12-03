import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from uuid import uuid4
from weakref import WeakValueDictionary

import discord
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from .enums import LoopType
from .filters import Filter
from .objects import Track
from . import metrics

log = logging.getLogger("vocard.snapshots")
VERSION = 1
LEASE = timedelta(seconds=45)
RETENTION = timedelta(days=2)


@dataclass(frozen=True)
class SavedRequester:
    id: int
    name: str
    display_avatar: object
    bot: bool = True

    @property
    def mention(self):
        return f"<@{self.id}>"

    @property
    def display_name(self):
        return self.name

    def __hash__(self):
        return hash(self.id)


def track_snapshot(track):
    return {
        "track_id": track.track_id,
        "requester_id": track.requester.id if track.requester else None,
        "info": track.info,
        "artist_url": track.artist_url,
        "position": track.position,
        "end_time": track.end_time,
    }


def player_snapshot(player):
    queue = player.queue
    current_index = next((i for i, track in enumerate(queue._queue) if track is player.current), None)
    controller = player.controller
    position = player.position
    if player.current and player._last_position > 0 and position == 0:
        position = player._last_position
    return {
        "guild_id": player.guild.id,
        "channel_id": player.channel.id,
        "text_channel_id": player.context.channel.id,
        "controller_id": controller.id if controller else None,
        "controller_channel_id": controller.channel.id if controller else None,
        "request_channel": player.settings.get("music_request_channel"),
        "node": player.node._identifier,
        "queue": {
            "type": type(queue).__name__.lower(),
            "tracks": [track_snapshot(track) for track in queue._queue],
            "position": queue._position,
            "repeat_mode": queue._repeat.mode.name,
            "repeat_position": queue._repeat_position,
            "current_index": current_index,
            "detached_current": track_snapshot(player.current) if player.current and current_index is None else None,
        },
        "dj": player.dj.id,
        "is_paused": player._paused,
        "paused_since": player.paused_since,
        "position": int(position),
        "play_attempt": player._play_attempt,
        "autoplay": player.autoplay,
        "volume": player.volume,
        "stopped": player.playback_stopped,
        "inactive_at": player.inactive_cleanup_at,
        "filters": [
            {"tag": item.tag, "scope": item.scope, "payload": item.payload}
            for item in player.filters.get_filters()
        ],
    }


def restore_queue(player, data, version=VERSION):
    def load_track(saved):
        if not saved:
            return None
        try:
            encoded = saved["track_id"]
            info = dict(saved.get("info") or Track.decode(encoded))
            if not info.get("uri"):
                info.pop("uri", None)
            if not encoded or not info.get("identifier") or not isinstance(info.get("length"), (int, float)):
                raise ValueError
            requester_id = saved.get("requester_id")
            requester = player.guild.get_member(requester_id) if requester_id else None
            if not requester:
                user = player.bot.user
                requester = SavedRequester(requester_id, user.name, user.display_avatar) if requester_id else user
            track = Track(track_id=encoded, info=info, requester=requester, artist_url=saved.get("artist_url"))
            track.position = saved.get("position", track.position)
            track.end_time = saved.get("end_time")
            return track
        except Exception:
            log.warning("snapshot_track_skipped reason=invalid_track")
            return None

    def index(value, length):
        return max(0, min(length, int(value or 0)))

    queue = data.get("queue", {})
    tracks = [load_track(saved) for saved in queue.get("tracks", [])]
    position = index(queue.get("position"), len(tracks))
    repeat_position = index(queue.get("repeat_position"), len(tracks))
    current_index = queue.get("current_index") if version else position - 1
    current = load_track(queue.get("detached_current"))
    if isinstance(current_index, int) and 0 <= current_index < len(tracks):
        current = tracks[current_index]
    player.queue._queue = [track for track in tracks if track is not None]
    player.queue._position = sum(track is not None for track in tracks[:position])
    player.queue._repeat_position = sum(track is not None for track in tracks[:repeat_position])
    mode = LoopType.__members__.get(queue.get("repeat_mode"), LoopType.OFF)
    if current is None and mode == LoopType.TRACK:
        mode = LoopType.OFF
    player.queue._repeat.set_mode(mode)
    return current


def restore_filters(player, data):
    for saved in data.get("filters", []):
        item = Filter()
        item.tag = saved["tag"]
        item.scope = saved.get("scope")
        item.payload = saved["payload"]
        player.filters.add_filter(filter=item)


def resume_position(track, position):
    if track.is_stream or not track.is_seekable:
        return 0
    limit = min(track.length, track.end_time or track.length)
    return max(0, min(int(position or 0), int(limit) - 1))


class SnapshotStore:
    def __init__(self, collection, bot):
        self.collection = collection
        self.bot = bot
        self.owner = uuid4().hex
        self.interval = float(os.getenv("VOCARD_SNAPSHOT_INTERVAL", "15"))
        self.parallelism = int(os.getenv("VOCARD_RESTORE_CONCURRENCY", "4"))
        if not 1 <= self.interval <= 300 or not 1 <= self.parallelism <= 32:
            raise ValueError("Invalid snapshot settings")
        self.locks = WeakValueDictionary()
        self.players = {}
        self.writes = {}
        self.ready_shards = set()
        self.restoring = {}
        self.draining = False
        self.worker = None
        self.write_slots = asyncio.Semaphore(16)

    async def start(self):
        await self.collection.create_index([("active", 1), ("shard_count", 1), ("shard_id", 1)])
        await self.collection.create_index("expires_at", expireAfterSeconds=0)
        self.worker = asyncio.create_task(self.checkpoint())

    def node_key(self, identifier):
        shards = self.bot.shard_ids
        return "node:" + (",".join(str(shard) for shard in sorted(shards)) if shards else "all") + ":" + identifier

    async def node_session(self, identifier):
        document = await self.collection.find_one({"_id": self.node_key(identifier)})
        return document["session_id"] if document else None

    async def remember_node_session(self, identifier, session_id):
        await self.collection.update_one(
            {"_id": self.node_key(identifier)}, {"$set": {"session_id": session_id}}, upsert=True,
        )

    @asynccontextmanager
    async def guild_lock(self, guild_id):
        lock = self.locks.get(guild_id)
        if lock is None:
            lock = self.locks[guild_id] = asyncio.Lock()
        async with lock:
            yield

    async def acquire(self, guild_id):
        if self.draining:
            return None
        started = time.monotonic()
        try:
            async with asyncio.timeout(5):
                await self.collection.update_one(
                    {"_id": guild_id},
                    {"$setOnInsert": {"active": False, "shard_key": guild_id >> 22, "revision": 0}},
                    upsert=True,
                )
                claim = await self.collection.find_one_and_update(
                    {"_id": guild_id, "$expr": {"$lte": [{"$ifNull": ["$lease_until", "$$NOW"]}, "$$NOW"]}},
                    [{"$set": {
                        "owner": self.owner, "lease_until": mongo_deadline(LEASE),
                        "expires_at": mongo_deadline(RETENTION),
                        "generation": {"$add": [{"$ifNull": ["$generation", 0]}, 1]},
                    }}],
                    return_document=ReturnDocument.AFTER,
                )
                if claim:
                    claim["deadline"] = started + LEASE.total_seconds()
                return claim
        except DuplicateKeyError:
            return None

    def attach(self, player, claim):
        player._snapshot_store = self
        player._snapshot_claim = claim
        player._snapshot_revision = claim["revision"]
        interval = min(self.interval, LEASE.total_seconds() / 3)
        player._snapshot_due = time.monotonic() + (player.guild.id % 1000) / 1000 * interval
        self.players[player.guild.id] = player

    async def release(self, claim):
        try:
            async with asyncio.timeout(5):
                await self.collection.update_one(
                    self.selector(claim), {"$currentDate": {"lease_until": True}},
                )
        except Exception as error:
            log.warning("snapshot_release_failed error=%s", type(error).__name__)

    async def invalidate(self, claim):
        async with asyncio.timeout(5):
            await self.collection.update_one(
                self.active_owner(claim), {"$set": {"active": False}, "$unset": {"snapshot": ""}},
            )

    def selector(self, claim):
        return {"_id": claim["_id"], "owner": self.owner, "generation": claim["generation"]}

    def active_owner(self, claim):
        return {**self.selector(claim), "$expr": {"$gt": ["$lease_until", "$$NOW"]}}

    def schedule(self, player, *, active=True):
        if self.draining or (active and (player._closing or player._restoring_snapshot)):
            return
        guild_id = player.guild.id
        task = self.writes.get(guild_id)
        if task and not task.done():
            player._snapshot_dirty = active
            return
        self.writes[guild_id] = asyncio.create_task(self.flush(player, active=active))

    async def flush(self, player, *, active=True):
        try:
            while True:
                player._snapshot_dirty = False
                await self.write(player, active=active)
                if not player._snapshot_dirty or player._closing or self.draining:
                    break
        finally:
            if self.writes.get(player.guild.id) is asyncio.current_task():
                self.writes.pop(player.guild.id, None)

    async def write(self, player, *, active):
        started = time.monotonic()
        operation = "save" if active else "invalidate"
        coordinator = getattr(self.bot, "gateway_coordinator", None)
        if coordinator and not coordinator.owns_group:
            metrics.snapshot_operations.labels(operation, "stale_owner").inc()
            return False
        claim = player._snapshot_claim
        player._snapshot_revision += 1
        revision = player._snapshot_revision
        selector = {
            **self.active_owner(claim),
            "revision": {"$lt": revision},
        }
        try:
            shard_count = self.bot.shard_count
            values = {
                "version": VERSION, "revision": revision, "active": active,
                "updated_at": "$$NOW", "expires_at": mongo_deadline(RETENTION), "lease_until": mongo_deadline(LEASE),
                "shard_count": shard_count, "shard_id": (claim["_id"] >> 22) % shard_count,
            }
            if active:
                values["snapshot"] = {"$literal": player_snapshot(player)}
            update = [{"$set": values}]
            if not active:
                update.append({"$unset": "snapshot"})
            async with asyncio.timeout(8):
                async with self.write_slots:
                    result = await self.collection.update_one(selector, update)
            if result.matched_count:
                claim["deadline"] = started + LEASE.total_seconds()
                player._snapshot_due = time.monotonic() + min(self.interval, LEASE.total_seconds() / 3)
                metrics.snapshot_operations.labels(operation, "ok").inc()
                return True
            metrics.snapshot_operations.labels(operation, "stale_owner").inc()
            log.warning("snapshot_write_skipped reason=stale_owner active=%s", active)
        except Exception as error:
            metrics.snapshot_operations.labels(operation, "error").inc()
            log.warning("snapshot_write_failed error=%s active=%s", type(error).__name__, active)
        finally:
            metrics.snapshot_latency.labels(operation).observe(time.monotonic() - started)
        return False

    async def checkpoint(self):
        while True:
            await asyncio.sleep(1)
            now = time.monotonic()
            for player in tuple(self.players.values()):
                if player.channel and player._snapshot_due <= now and player.guild.id not in self.writes:
                    self.schedule(player)

    async def detach(self, player):
        guild_id = player.guild.id
        if task := self.writes.get(guild_id):
            await asyncio.shield(task)
        if not self.draining and not player._restoring_snapshot:
            if not await self.write(player, active=False) and self.owns(player):
                await self.write(player, active=False)

    async def disconnected(self, player):
        if self.players.get(player.guild.id) is player:
            del self.players[player.guild.id]
        await self.release(player._snapshot_claim)

    async def drain(self):
        self.draining = True
        if self.worker:
            self.worker.cancel()
        tasks = list(self.restoring.values())
        for task in tasks:
            task.cancel()
        players = [player for player in self.players.values() if player.channel and not player._closing
                   and not player._restoring_snapshot]
        try:
            async with asyncio.timeout(8):
                await asyncio.gather(*[self.final_checkpoint(player) for player in players], *tasks, return_exceptions=True)
        except TimeoutError:
            log.warning("snapshot_drain_timeout")

    async def final_checkpoint(self, player):
        async with player._advance_lock, player._request_lock:
            if player.channel and not player._closing:
                await self.write(player, active=True)

    async def for_shard(self, shard_id, shard_count):
        now = datetime.now(timezone.utc)
        query = {
            "active": True, "expires_at": {"$gt": now}, "version": {"$in": [0, VERSION]},
            "$or": [
                {"shard_count": shard_count, "shard_id": shard_id},
                {"shard_count": {"$ne": shard_count},
                 "$expr": {"$eq": [{"$mod": ["$shard_key", shard_count]}, shard_id]}},
            ],
        }
        # The stored shard key permits repartitioning when Discord changes the shard count.
        async for document in self.collection.find(query):
            yield document

    def owns(self, player):
        coordinator = getattr(self.bot, "gateway_coordinator", None)
        return time.monotonic() < player._snapshot_claim["deadline"] and (not coordinator or coordinator.owns_group)


def mongo_deadline(delay):
    return {"$add": ["$$NOW", int(delay.total_seconds() * 1000)]}
