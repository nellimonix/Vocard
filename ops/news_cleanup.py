"""Python 3.12, Linux production container, file: ops/news_cleanup.py.
Removes Discord channel-follow system notices created by the news backfill.
Dry run by default; pass --apply to delete matching messages.
"""

import asyncio
import json
import os
import signal
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import aiohttp
from motor.motor_asyncio import AsyncIOMotorClient

from news_backfill import (
    CHANNEL_SETTING,
    PRODUCTION_BOT,
    SOURCE_CHANNEL,
    WEBHOOK_SETTING,
    DiscordAPI,
    log_event,
    valid_snowflake,
)


def parse_time(value):
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def message_time(message):
    try:
        value = datetime.fromisoformat((message.get("timestamp") or "").replace("Z", "+00:00"))
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def parse_args(argv=None):
    import argparse

    parser = argparse.ArgumentParser(description="Delete channel-follow system notices from subscribed channels.")
    parser.add_argument("--apply", action="store_true", help="Delete notices (default is dry run).")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--rps", type=float, default=20.0)
    parser.add_argument("--max-pages", type=int, default=10)
    parser.add_argument("--since", default="2026-12-16T08:20:00+00:00")
    parser.add_argument("--settings", default="")
    parser.add_argument("--failures", default="")
    parser.add_argument("--bot-id", type=int, default=PRODUCTION_BOT)
    return parser.parse_args(argv)


async def run(args):
    settings_path = Path(args.settings or os.getenv("SETTINGS_PATH") or Path(__file__).resolve().parent.parent / "settings.json")
    config = json.loads(settings_path.read_text(encoding="utf-8-sig"))
    token = config.get("token") or os.getenv("DISCORD_TOKEN")
    mongo_url = config.get("mongodb_url") or os.getenv("MONGODB_URL")
    mongo_name = config.get("mongodb_name") or os.getenv("MONGODB_NAME")
    if not token or not mongo_url or not mongo_name:
        raise RuntimeError("settings.json must contain token, mongodb_url and mongodb_name")
    since = parse_time(args.since)

    client = AsyncIOMotorClient(mongo_url, serverSelectionTimeoutMS=10000, maxPoolSize=10)
    try:
        collection = client[mongo_name]["Settings"]
        query = {CHANNEL_SETTING: {"$exists": True}, WEBHOOK_SETTING: {"$exists": True}}
        total = await collection.count_documents(query)
        log_event("preflight", total_targets=total, apply=args.apply, since=args.since)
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
            if status != 200 or not isinstance(body, dict) or int(body.get("id", 0)) != SOURCE_CHANNEL:
                raise RuntimeError(f"Cannot read source channel: HTTP {status} {body}")
            source_name = body.get("name") or ""

            cursor = collection.find(query, {"_id": 1, CHANNEL_SETTING: 1}).sort("_id", 1)
            if args.limit:
                cursor = cursor.limit(args.limit)
            documents = await cursor.to_list(length=args.limit or None)
            log_event("start", targets=len(documents), workers=args.workers, rps=args.rps, max_pages=args.max_pages)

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
                        failed=counters["failed"], deleted=counters["deleted"],
                        rate_limits=api.stats["rate_limits"], requests=api.stats["requests"],
                        elapsed=round(elapsed, 1), rate=round(processed / elapsed, 2),
                    )

            async def handle(document):
                guild_id = document.get("_id")
                channel_id = document.get(CHANNEL_SETTING)
                if not valid_snowflake(guild_id) or not valid_snowflake(channel_id):
                    counters["failed"] += 1
                    counters["invalid"] += 1
                    write_failure({"event": "failed", "guild_id": str(guild_id), "channel_id": str(channel_id), "status": "invalid"})
                    return
                found = []
                before = None
                for _ in range(max(1, args.max_pages)):
                    suffix = f"&before={before}" if before else ""
                    status, body = await api.request("GET", f"/channels/{channel_id}/messages?limit=100{suffix}")
                    if status != 200 or not isinstance(body, list):
                        counters["failed"] += 1
                        counters[f"get_http_{status}"] += 1
                        message = body.get("message") if isinstance(body, dict) else str(body)
                        write_failure({
                            "event": "failed", "guild_id": str(guild_id), "channel_id": str(channel_id),
                            "status": status, "message": message,
                        })
                        return
                    for message in body:
                        author = message.get("author") or {}
                        content = message.get("content") or ""
                        if (message.get("type") == 12 and author.get("id") == str(args.bot_id)
                                and (not source_name or source_name in content)):
                            found.append(str(message.get("id")))
                    if found or not body or len(body) < 100:
                        break
                    oldest = message_time(body[-1])
                    if since and oldest and oldest < since:
                        break
                    before = body[-1].get("id")
                    if not before:
                        break
                if not found:
                    counters["failed"] += 1
                    counters["not_found"] += 1
                    write_failure({
                        "event": "failed", "guild_id": str(guild_id), "channel_id": str(channel_id),
                        "status": "not_found", "message": None,
                    })
                    return
                deleted_any = False
                for message_id in found:
                    status, body = await api.request("DELETE", f"/channels/{channel_id}/messages/{message_id}")
                    if status in (200, 204):
                        counters["deleted"] += 1
                        deleted_any = True
                    elif status == 404:
                        counters["already_gone"] += 1
                    else:
                        counters["failed"] += 1
                        counters[f"delete_http_{status}"] += 1
                        write_failure({
                            "event": "failed", "guild_id": str(guild_id), "channel_id": str(channel_id),
                            "status": status, "message_id": message_id,
                            "message": body.get("message") if isinstance(body, dict) else str(body),
                        })
                        return
                if deleted_any:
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
            log_event(
                "summary", processed=counters["ok"] + counters["failed"], ok=counters["ok"],
                failed=counters["failed"], deleted=counters["deleted"],
                rate_limits=api.stats["rate_limits"], requests=api.stats["requests"],
                elapsed_seconds=round(time.monotonic() - started, 1),
                breakdown={key: value for key, value in counters.items()
                           if key not in ("ok", "failed", "deleted")},
                stopped_early=stop.is_set(),
            )
            if failures:
                failures.close()
            return 0 if counters["failed"] == 0 else 2
    finally:
        client.close()


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(run(parse_args())))
    except KeyboardInterrupt:
        sys.exit(130)
