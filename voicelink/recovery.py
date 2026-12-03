import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone

import discord

from .enums import RequestMethod
from .exceptions import NoNodesAvailable
from .mongodb import MongoDBHandler
from .player import Player
from .pool import NodePool
from .queue import QUEUE_TYPES
from .snapshots import RETENTION, VERSION, resume_position, restore_filters, restore_queue
from . import metrics
from .utils import TempCtx

log = logging.getLogger("vocard.recovery")


class PlayerRecovery:
    def __init__(self, bot, store):
        self.bot = bot
        self.store = store
        self.slots = asyncio.Semaphore(store.parallelism)
        self.legacy_imported = asyncio.Event()
        self.completed_shards = set()
        self.restored_guilds = set()

    async def import_legacy(self, records):
        now = datetime.now(timezone.utc)
        try:
            for data in records or []:
                guild_id = data.get("guild_id")
                if not guild_id or not data.get("channel_id"):
                    continue
                async with asyncio.timeout(5):
                    await self.store.collection.update_one(
                        {"_id": guild_id},
                        {"$setOnInsert": {
                            "version": 0, "revision": 0, "active": True, "snapshot": data,
                            "shard_key": guild_id >> 22, "updated_at": now, "expires_at": now + RETENTION,
                        }},
                        upsert=True,
                    )
        except Exception as error:
            log.warning("legacy_snapshot_import_failed error=%s", type(error).__name__)
            return False
        finally:
            self.legacy_imported.set()
        return True

    def ready(self, shard_id):
        store = self.store
        store.ready_shards.add(shard_id)
        if not store.draining and (shard_id not in store.restoring or store.restoring[shard_id].done()):
            store.restoring[shard_id] = asyncio.create_task(self.restore_shard(shard_id))

    async def restore_shard(self, shard_id):
        await self.legacy_imported.wait()
        for delay in (0, 3, 10, 45):
            await asyncio.sleep(delay)
            if self.store.draining or shard_id not in self.store.ready_shards:
                return
            retry = False
            try:
                async with asyncio.TaskGroup() as tasks:
                    batch = []
                    async for document in self.store.for_shard(shard_id, self.bot.shard_count):
                        batch.append(tasks.create_task(self.restore_guild(document["_id"], shard_id)))
                        if len(batch) >= self.store.parallelism:
                            results = await asyncio.gather(*batch)
                            retry = retry or not all(results)
                            batch.clear()
                    if batch:
                        results = await asyncio.gather(*batch)
                        retry = retry or not all(results)
            except Exception as error:
                log.warning("snapshot_shard_failed shard=%s error=%s", shard_id, type(error).__name__)
                retry = True
            if not retry:
                self.completed_shards.add(shard_id)
                return

    async def restore_guild(self, guild_id, shard_id):
        async with self.slots, self.store.guild_lock(guild_id):
            if self.store.draining or shard_id not in self.store.ready_shards:
                return False
            guild = self.bot.get_guild(guild_id)
            if guild and guild.voice_client:
                metrics.restore_events.labels("already_active").inc()
                return True
            if guild and guild.unavailable:
                metrics.restore_events.labels("guild_unavailable").inc()
                return False
            started = time.monotonic()
            claim = player = None
            try:
                claim = await self.store.acquire(guild_id)
                if not claim:
                    metrics.restore_events.labels("leased").inc()
                    return False
                if not claim.get("active") or claim.get("version") not in (0, VERSION):
                    return True
                data = claim["snapshot"]
                channel = guild.get_channel(data["channel_id"]) if guild else None
                if not isinstance(channel, (discord.VoiceChannel, discord.StageChannel)):
                    await self.store.invalidate(claim)
                    metrics.restore_events.labels("voice_channel_missing").inc()
                    log.info("snapshot_restore_skipped guild=%s reason=voice_channel_missing", guild_id)
                    return True
                permissions = channel.permissions_for(guild.me)
                if not permissions.connect or not permissions.speak:
                    metrics.restore_events.labels("voice_permissions").inc()
                    log.info("snapshot_restore_skipped guild=%s reason=voice_permissions", guild_id)
                    return True
                settings = dict(await MongoDBHandler.get_settings(guild_id))
                if queue_type := data.get("queue", {}).get("type"):
                    if queue_type in QUEUE_TYPES:
                        settings["queue_type"] = queue_type
                request = settings.get("music_request_channel") or {}
                text = (guild.get_channel_or_thread(request.get("text_channel_id"))
                        or guild.get_channel_or_thread(data.get("text_channel_id")) or channel)
                dj = (guild.get_member(data.get("dj"))
                      or next((member for member in channel.members if not member.bot), guild.me))
                queue = data.get("queue", {})
                index = queue.get("current_index")
                entries = queue.get("tracks", [])
                active = entries[index] if isinstance(index, int) and 0 <= index < len(entries) else queue.get("detached_current")
                source = ((active or {}).get("info") or {}).get("sourceName")
                preferred = data.get("node")
                try:
                    node = await NodePool.reserve_node(identifier=preferred, source=source)
                except NoNodesAvailable:
                    node = await NodePool.reserve_node(source=source)
                player = Player(self.bot, channel, TempCtx(dj, text), settings, node=node)
                player._restoring_snapshot = True
                self.store.attach(player, claim)
                await channel.connect(cls=player)
                await self.restore_player(player, data, claim["version"])
                player._restoring_snapshot = False
                player.update_pause_timer()
                player.save_snapshot()
                last_saved = claim.get("updated_at")
                if last_saved:
                    metrics.snapshot_age.observe(max(0, time.time() - last_saved.replace(tzinfo=timezone.utc).timestamp()))
                metrics.restore_events.labels("restored").inc()
                self.restored_guilds.add(guild_id)
                log.info("snapshot_restored guild=%s shard=%s", guild_id, shard_id)
                return True
            except (Exception, asyncio.CancelledError) as error:
                if player:
                    await player.disconnect()
                    claim = None
                if isinstance(error, asyncio.CancelledError):
                    raise
                reason = "node_unavailable" if isinstance(error, NoNodesAvailable) else "error"
                metrics.restore_events.labels(reason).inc()
                log.warning("snapshot_restore_failed guild=%s error=%s", guild_id, type(error).__name__)
                return False
            finally:
                metrics.restore_latency.observe(time.monotonic() - started)
                if claim and (not player or guild.voice_client is not player):
                    await self.store.release(claim)

    async def restore_player(self, player, data, version):
        current = restore_queue(player, data, version)
        restore_filters(player, data)
        player.settings["autoplay"] = data.get("autoplay", player.autoplay)
        volume = int(data.get("volume", player.volume))
        player._volume = volume
        player.playback_stopped = data.get("stopped", False)
        if data.get("controller_id"):
            channel = player.guild.get_channel_or_thread(data.get("controller_channel_id"))
            binding = player.settings.get("music_request_channel") or {}
            if channel and binding.get("text_channel_id", channel.id) == channel.id:
                player.controller = channel.get_partial_message(data["controller_id"])

        async with asyncio.timeout(25):
            await player._voice_ready.wait()
            await player._audio_ready.wait()
        paused = bool(data.get("is_paused"))
        adopted = False
        if current and player.node.resumed and data.get("node") == player.node._identifier and data.get("play_attempt"):
            existing = await player.send(RequestMethod.GET)
            track = existing.get("track") or {}
            attempt = (track.get("userData") or {}).get("yamusic_attempt")
            if current.track_id == track.get("encoded") and attempt == data["play_attempt"]:
                player._current = current
                player._play_attempt = attempt
                player._ending_track = current
                player._last_position = int((existing.get("state") or {}).get("position", 0))
                player._last_update = time.time() * 1000
                adopted = True
                metrics.restore_events.labels("lavalink_resumed").inc()
        start = resume_position(current, data.get("position")) if current and not adopted else 0
        if paused and start:
            end = min(current.length, current.end_time or current.length)
            start = min(start, max(0, int(end) - 300))
        prime_paused_track = paused and start > 0
        await player.send(RequestMethod.PATCH, data={
            "volume": 0 if prime_paused_track else volume,
            "paused": bool(current and paused and not prime_paused_track),
            "filters": player.filters.get_all_payloads(),
        })
        player._paused = paused if adopted else False
        if current and not adopted:
            await player.play(current, start=start, paused=paused and not prime_paused_track)
            async with asyncio.timeout(12):
                await player._track_ready.wait()
                if prime_paused_track:
                    while player.current is current:
                        playing = await player.send(RequestMethod.GET)
                        position = (playing.get("state") or {}).get("position", 0)
                        if player.current is current and position > start:
                            await player.send(RequestMethod.PATCH, data={"paused": True, "volume": volume})
                            player._paused = True
                            player._last_position = max(position, player._last_position)
                            player._last_update = time.time() * 1000
                            break
                        await asyncio.sleep(.1)
                    if player.current is None:
                        await player.send(RequestMethod.PATCH, data={"volume": volume})
            if player.current is None:
                metrics.restore_events.labels("stale_track").inc()
                await player.do_next()
        elif not current and not player.queue.is_empty and not player.playback_stopped:
            await player.do_next()
        if current and player.current is current and player._paused:
            player.paused_since = data.get("paused_since") or time.time()
        if deadline := data.get("inactive_at"):
            player._schedule_inactive_cleanup_timer(max(0, deadline - time.time()))
        elif not player.current and player.queue.is_empty:
            player._schedule_inactive_cleanup_timer()
        if not player._controller_view:
            await player.invoke_controller()
        await player.update_voice_status()
