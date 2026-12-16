"""Python 3.12, Linux production container, file: ops/news_backfill.py.
Follows the official YaMusic news channel into stored announcement channels.
Dry run by default; pass --apply to create channel followers.
"""

import argparse
import asyncio
import json
import logging
import os
import signal
import sys
import time
from collections import Counter
from pathlib import Path

import aiohttp
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.write_concern import WriteConcern

SOURCE_GUILD = 1180276833095262340
SOURCE_CHANNEL = 1180279355847491704
PRODUCTION_BOT = 1171294403072118854
CHANNEL_SETTING = "announcement_channel_id"
WEBHOOK_SETTING = "news_webhook_id"
API = "https://discord.com/api/v10"


def log_event(event, **fields):
    print(json.dumps({"event": event, **fields}, ensure_ascii=True, separators=(",", ":")), flush=True)


def valid_snowflake(value):
    return isinstance(value, int) and not isinstance(value, bool) and 0 < value < 2**63


def webhook_id_from_response(body):
    if not isinstance(body, dict):
        return None
    raw = body.get("webhook_id", body.get("id"))
    if isinstance(raw, str) and raw.isdecimal() and len(raw) <= 20:
        raw = int(raw)
    return raw if valid_snowflake(raw) else None


class DiscordAPI:
    def __init__(self, session, rps):
        self.session = session
        self.interval = 1.0 / max(rps, 0.1)
        self.lock = asyncio.Lock()
        self.next_at = 0.0
        self.block_until = 0.0
        self.stats = Counter()

    def block(self, seconds):
        self.block_until = max(self.block_until, time.monotonic() + max(float(seconds), 0.0))

    async def wait_slot(self):
        async with self.lock:
            now = time.monotonic()
            when = max(self.next_at, self.block_until)
            if when > now:
                await asyncio.sleep(when - now)
                now = time.monotonic()
            self.next_at = now + self.interval

    def apply_headers(self, response):
        if response.headers.get("X-RateLimit-Remaining") == "0":
            try:
                self.block(float(response.headers.get("X-RateLimit-Reset-After", "1")) + 0.15)
            except ValueError:
                pass

    async def request(self, method, path, *, payload=None, retries=6):
        url = API + path
        attempt = 0
        while True:
            await self.wait_slot()
            self.stats["requests"] += 1
            try:
                async with self.session.request(method, url, json=payload, allow_redirects=False) as response:
                    self.apply_headers(response)
                    try:
                        body = await response.json(content_type=None)
                    except (aiohttp.ContentTypeError, ValueError):
                        body = {"message": (await response.text())[:300]}
                    if response.status == 429:
                        self.stats["rate_limits"] += 1
                        retry_after = body.get("retry_after") if isinstance(body, dict) else None
                        if retry_after is None:
                            retry_after = response.headers.get("Retry-After", "1")
                        self.block(float(retry_after) + 0.25)
                        if attempt >= 40:
                            return response.status, body
                        attempt += 1
                        continue
                    if 200 <= response.status < 300:
                        return response.status, body
                    if response.status >= 500:
                        if attempt >= retries:
                            return response.status, body
                        await asyncio.sleep(min(2**attempt, 30) + 0.25)
                        attempt += 1
                        continue
                    return response.status, body
            except (aiohttp.ClientConnectionError, asyncio.TimeoutError) as error:
                if attempt >= retries:
                    return 0, {"message": type(error).__name__}
                await asyncio.sleep(min(2**attempt, 30) + 0.5)
                attempt += 1

    async def follow(self, channel_id):
        return await self.request(
            "POST", f"/channels/{SOURCE_CHANNEL}/followers",
            payload={"webhook_channel_id": str(channel_id)},
        )

    async def delete_webhook(self, webhook_id):
        return await self.request("DELETE", f"/webhooks/{webhook_id}", retries=3)


async def remove_follow_notice(api, channel_id, bot_id, source_name):
    status, body = await api.request("GET", f"/channels/{channel_id}/messages?limit=10")
    if status != 200 or not isinstance(body, list):
        return False
    removed = False
    for message in body:
        author = message.get("author") or {}
        content = message.get("content") or ""
        if (message.get("type") == 12 and author.get("id") == str(bot_id)
                and (not source_name or source_name in content)):
            delete_status, _ = await api.request(
                "DELETE", f"/channels/{channel_id}/messages/{message.get('id')}",
            )
            if delete_status in (200, 204):
                removed = True
    return removed


async def save_subscription(settings, guild_id, channel_id, webhook_id):
    try:
        result = await settings.update_one(
            {"_id": guild_id, CHANNEL_SETTING: channel_id, WEBHOOK_SETTING: {"$exists": False}},
            {"$set": {WEBHOOK_SETTING: webhook_id}},
        )
        return result.modified_count == 1
    except Exception:
        logging.exception("MongoDB update failed for guild %s channel %s", guild_id, channel_id)
        return False


async def run(args):
    settings_path = Path(args.settings or os.getenv("SETTINGS_PATH") or Path(__file__).resolve().parent.parent / "settings.json")
    config = json.loads(settings_path.read_text(encoding="utf-8-sig"))
    token = config.get("token") or os.getenv("DISCORD_TOKEN")
    mongo_url = config.get("mongodb_url") or os.getenv("MONGODB_URL")
    mongo_name = config.get("mongodb_name") or os.getenv("MONGODB_NAME")
    if not token or not mongo_url or not mongo_name:
        raise RuntimeError("settings.json must contain token, mongodb_url and mongodb_name")

    client = AsyncIOMotorClient(mongo_url, serverSelectionTimeoutMS=10000, maxPoolSize=10)
    try:
        collection = client[mongo_name].get_collection(
            "Settings", write_concern=WriteConcern(w="majority", j=True, wtimeout=15000),
        )
        query = {CHANNEL_SETTING: {"$exists": True}, WEBHOOK_SETTING: {"$exists": False}}
        total = await collection.count_documents(query)
        already = await collection.count_documents({WEBHOOK_SETTING: {"$exists": True}})
        log_event("preflight", total_targets=total, already_following=already, settings=str(settings_path), apply=args.apply)
        if not args.apply:
            sample = []
            async for row in collection.find(query, {"_id": 1, CHANNEL_SETTING: 1}).limit(5):
                sample.append({"guild_id": str(row["_id"]), "channel_id": str(row.get(CHANNEL_SETTING))})
            log_event("dry_run", sample=sample)
            return 0

        headers = {
            "Authorization": "Bot " + token,
            "User-Agent": "DiscordBot (https://github.com/discord/discord-api-docs, 1.0)",
        }
        timeout = aiohttp.ClientTimeout(total=30, connect=10)
        async with aiohttp.ClientSession(headers=headers, timeout=timeout) as session:
            api = DiscordAPI(session, args.rps)
            status, body = await api.request("GET", "/users/@me")
            if status != 200 or not isinstance(body, dict) or body.get("id") != str(args.bot_id):
                raise RuntimeError(f"Unexpected Discord bot identity: HTTP {status} {body}")
            status, body = await api.request("GET", f"/channels/{SOURCE_CHANNEL}")
            if status != 200 or not isinstance(body, dict):
                raise RuntimeError(f"Cannot read source channel: HTTP {status} {body}")
            if int(body.get("id", 0)) != SOURCE_CHANNEL or int(body.get("guild_id", 0)) != SOURCE_GUILD or body.get("type") != 5:
                raise RuntimeError("Source channel is not the YaMusic announcement channel")
            source_channel_name = body.get("name") or ""

            cursor = collection.find(query, {"_id": 1, CHANNEL_SETTING: 1}).sort("_id", 1)
            if args.limit:
                cursor = cursor.limit(args.limit)
            documents = await cursor.to_list(length=args.limit or None)
            log_event("start", targets=len(documents), workers=args.workers, rps=args.rps)

            failures_path = Path(args.failures) if args.failures else None
            failures = failures_path.open("a", encoding="utf-8") if failures_path else None
            counters = Counter()
            started = time.monotonic()
            stop = asyncio.Event()
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    loop.add_signal_handler(sig, stop.set)
                except (NotImplementedError, RuntimeError):
                    pass

            def write_failure(record):
                if failures:
                    failures.write(json.dumps(record, ensure_ascii=True, separators=(",", ":")) + "\n")
                    failures.flush()

            iterator = iter(documents)
            progress_lock = asyncio.Lock()
            last_progress = [0.0]

            async def progress(force=False):
                now = time.monotonic()
                if not force and now - last_progress[0] < 5:
                    return
                async with progress_lock:
                    if not force and now - last_progress[0] < 5:
                        return
                    last_progress[0] = now
                    processed = counters["ok"] + counters["failed"]
                    elapsed = max(now - started, 0.001)
                    log_event(
                        "progress", processed=processed, total=len(documents), ok=counters["ok"],
                        failed=counters["failed"], rate_limits=api.stats["rate_limits"],
                        requests=api.stats["requests"], elapsed=round(elapsed, 1),
                        rate=round(processed / elapsed, 2),
                    )

            async def handle(document):
                guild_id = document.get("_id")
                channel_id = document.get(CHANNEL_SETTING)
                if not valid_snowflake(guild_id) or not valid_snowflake(channel_id):
                    counters["failed"] += 1
                    counters["invalid"] += 1
                    write_failure({"event": "failed", "guild_id": str(guild_id), "channel_id": str(channel_id), "status": "invalid"})
                    return
                status, body = await api.follow(channel_id)
                if status != 200 and not (200 <= status < 300):
                    counters["failed"] += 1
                    counters[f"http_{status}"] += 1
                    code = body.get("code") if isinstance(body, dict) else None
                    message = body.get("message") if isinstance(body, dict) else str(body)
                    write_failure({
                        "event": "failed", "guild_id": str(guild_id), "channel_id": str(channel_id),
                        "status": status, "code": code, "message": message,
                    })
                    return
                webhook_id = webhook_id_from_response(body)
                if webhook_id is None:
                    counters["failed"] += 1
                    counters["invalid_response"] += 1
                    write_failure({
                        "event": "failed", "guild_id": str(guild_id), "channel_id": str(channel_id),
                        "status": status, "message": "missing webhook id", "body": body,
                    })
                    return
                saved = False
                for _ in range(3):
                    saved = await save_subscription(collection, guild_id, channel_id, webhook_id)
                    if saved:
                        break
                    await asyncio.sleep(1)
                if not saved:
                    counters["failed"] += 1
                    counters["db_failed"] += 1
                    delete_status, delete_body = await api.delete_webhook(webhook_id)
                    write_failure({
                        "event": "failed", "guild_id": str(guild_id), "channel_id": str(channel_id),
                        "status": "db", "webhook_id": webhook_id, "delete_status": delete_status,
                    })
                    return
                if await remove_follow_notice(api, channel_id, args.bot_id, source_channel_name):
                    counters["notices_removed"] += 1
                counters["ok"] += 1

            async def worker():
                while not stop.is_set():
                    try:
                        document = next(iterator)
                    except StopIteration:
                        return
                    try:
                        await handle(document)
                    except Exception as error:
                        counters["failed"] += 1
                        counters["exception"] += 1
                        write_failure({
                            "event": "failed", "guild_id": str(document.get("_id")),
                            "channel_id": str(document.get(CHANNEL_SETTING)), "status": "exception",
                            "message": repr(error),
                        })
                    await progress()

            workers = [asyncio.create_task(worker()) for _ in range(max(1, args.workers))]
            await asyncio.gather(*workers)
            await progress(force=True)
            summary = {
                "event": "complete", "processed": counters["ok"] + counters["failed"],
                "ok": counters["ok"], "failed": counters["failed"],
                "rate_limits": api.stats["rate_limits"], "requests": api.stats["requests"],
                "elapsed_seconds": round(time.monotonic() - started, 1),
                "breakdown": {key: value for key, value in counters.items() if key not in ("ok", "failed")},
                "stopped_early": stop.is_set(),
            }
            log_event("summary", **{k: v for k, v in summary.items() if k != "event"})
            if failures:
                failures.close()
            return 0 if counters["failed"] == 0 else 2
    finally:
        client.close()


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Follow YaMusic news channel into stored announcement channels.")
    parser.add_argument("--apply", action="store_true", help="Create followers (default is dry run).")
    parser.add_argument("--limit", type=int, default=0, help="Process at most N settings rows.")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--rps", type=float, default=10.0)
    parser.add_argument("--settings", default="")
    parser.add_argument("--failures", default="")
    parser.add_argument("--bot-id", type=int, default=PRODUCTION_BOT)
    return parser.parse_args(argv)


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(run(parse_args())))
    except KeyboardInterrupt:
        sys.exit(130)
