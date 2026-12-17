import logging
import time

import aiohttp
from pymongo.errors import DuplicateKeyError


log = logging.getLogger("vocard.bot_lists")

ENDPOINTS = {
    "boticord": "https://api.boticord.top/v3/bots/{}/stats",
    "sdc": "https://api.server-discord.com/v2/bots/{}/stats",
    "discordbotlist": "https://discordbotlist.com/api/v1/bots/{}/stats",
    "discords": "https://discords.com/bots/api/bot/{}/setservers",
    "discord_bots_gg": "https://discord.bots.gg/api/v1/bots/{}/stats",
    "topgg": "https://top.gg/api/bots/{}/stats",
    "ondiscord": "https://bots.ondiscord.xyz/bot-api/bots/{}/guilds",
}


def payload(site, guilds, shards, voices):
    if site == "discordbotlist":
        return {"guilds": guilds, "voice_connections": voices}
    if site == "discords":
        return {"server_count": guilds}
    if site == "discord_bots_gg":
        return {"guildCount": guilds, "shardCount": shards}
    if site == "topgg":
        return {"server_count": guilds, "shard_count": shards}
    if site == "ondiscord":
        return {"guildCount": guilds}
    return {"servers": guilds, "shards": shards}


async def totals(bot, collection, now):
    coordinator = bot.gateway_coordinator
    ready = (await bot.readiness())["ready"]
    guilds = len(bot.guilds)
    voices = sum(bool(player.is_connected) for player in bot.voice_clients)
    if not coordinator:
        if ready and guilds and bot.shard_count and not bot.shard_ids:
            return guilds, voices
        return None

    plan = coordinator.plan
    key = f"group:{coordinator.group}"
    if not ready:
        await collection.delete_one({"_id": key, "owner": coordinator.owner})
        return None
    await collection.replace_one({"_id": key}, {
        "owner": coordinator.owner, "shards": list(coordinator.group_ids),
        "count": plan.count, "guilds": guilds, "voices": voices, "at": now,
    }, upsert=True)
    if 0 not in coordinator.group_ids:
        return None

    expected = {f"group:{name}": list(ids) for name, ids in plan.groups.items()}
    snapshots = await collection.find({
        "_id": {"$in": list(expected)}, "count": plan.count, "at": {"$gte": now - 360},
    }).to_list(length=len(expected))
    if {row["_id"]: row["shards"] for row in snapshots} != expected:
        return None
    owners = {shard: row["owner"] for row in snapshots for shard in row["shards"]}
    leases = {"_id": "shards", "$expr": {"$and": [
        {"$gt": [f"$leases.{shard}.expires_at", "$$NOW"]} for shard in owners
    ]}}
    leases.update({f"leases.{shard}.owner": owner for shard, owner in owners.items()})
    if not await coordinator.collection.find_one(leases, {"_id": 1}):
        return None
    guilds = sum(row["guilds"] for row in snapshots)
    if guilds:
        return guilds, sum(row["voices"] for row in snapshots)


class BotListStats:
    def __init__(self, settings, *, discord_token=None):
        if not isinstance(settings, dict):
            settings = {}
        self.application_id = str(settings.get("application_id") or "")
        self.tokens = {site: settings[site].strip() for site in ENDPOINTS
                       if isinstance(settings.get(site), str) and settings[site].strip()
                       and not (discord_token and discord_token in settings[site])}

    async def update(self, bot, database):
        if not self.tokens or str(bot.user.id) != self.application_id:
            return
        collection = database[f"BotListStats_{bot.user.id}"]
        now = int(time.time())
        pending = set(self.tokens)
        scheduled = await collection.find({
            "_id": {"$in": list(pending)}, "next": {"$gt": now},
        }, {"_id": 1}).to_list(length=len(pending))
        pending.difference_update(row["_id"] for row in scheduled)
        if not pending:
            return
        counts = await totals(bot, collection, now)
        if not counts:
            return
        guilds, voices = counts
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15),
                                         cookie_jar=aiohttp.DummyCookieJar()) as session:
            for site, token in self.tokens.items():
                if site not in pending:
                    continue
                try:
                    await self.publish(collection, session, site, token, now,
                                       payload(site, guilds, bot.shard_count, voices))
                except Exception as error:
                    log.warning("Bot list %s failed: %s", site, type(error).__name__)

    async def publish(self, collection, session, site, token, now, data):
        try:
            await collection.update_one(
                {"_id": site, "next": {"$lte": now}},
                {"$set": {"next": now + 900}}, upsert=True,
            )
        except DuplicateKeyError:
            return
        if site == "sdc" and not token.startswith("SDC "):
            token = "SDC " + token
        async with session.post(ENDPOINTS[site].format(self.application_id), json=data,
                                headers={"Authorization": token}, allow_redirects=False) as response:
            status = response.status
            success = 200 <= status < 300
            has_body = response.content_length != 0
            if success and site == "topgg" and response.content_length is None:
                has_body = bool((await response.read()).strip())
            if success and status != 204 and has_body:
                body = await response.json()
                success = (isinstance(body, dict) and body.get("ok") is not False
                           and body.get("success") is not False and body.get("status") not in (False, "error")
                           and not body.get("error"))
            retry = response.headers.get("Retry-After", "")
        if success:
            delay = 86400
            log.info("Bot list %s updated: %s", site, data)
        else:
            delay = 21600 if status in (400, 401, 403, 404) else 900
            if retry.isdecimal():
                delay = max(delay, int(retry))
            log.warning("Bot list %s rejected stats: HTTP %s", site, status)
        await collection.update_one({"_id": site}, {"$set": {"next": now + delay, "status": status}})
