import asyncio
import os
import time
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps

import aiohttp
import discord
from aiohttp import web
from discord.webhook.async_ import AsyncWebhookAdapter, async_context
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest


registry = CollectorRegistry()
latency_buckets = (.005, .01, .025, .05, .1, .25, .5, 1, 2, 3, 5, 10, 30, 60)


def counter(name, labels):
    return Counter("vocard_" + name, name, labels, registry=registry)


def gauge(name, labels=()):
    return Gauge("vocard_" + name, name, labels, registry=registry)


def duration(name, labels=(), buckets=latency_buckets):
    return Histogram("vocard_" + name, name, labels, registry=registry, buckets=buckets)


rest_operations = counter("discord_rest_operations", ("method", "route", "status"))
rest_attempts = counter("discord_rest_attempts", ("method", "route", "status"))
rest_latency = duration("discord_rest_operation_seconds", ("method", "route"))
attempt_latency = duration("discord_rest_attempt_seconds", ("method", "route"))
rest_wait = duration("discord_rest_wait_seconds", ("method", "route", "stage"))
rest_limits = counter("discord_rest_rate_limits", ("method", "route", "scope"))
retry_after = duration("discord_rest_retry_after_seconds", ("scope",))
interaction_latency = duration("discord_interaction_ack_seconds", ("kind",))
gateway_events = counter("discord_gateway_events", ("event",))
startup_time = duration("startup_seconds", buckets=(2, 5, 10, 20, 30, 60, 120, 180, 300, 600))
assigned_shards = gauge("discord_gateway_shards_assigned")
ready_shards = gauge("discord_gateway_shards_ready")
session_remaining = gauge("discord_gateway_session_starts_remaining")
snapshot_operations = counter("snapshot_operations", ("operation", "result"))
snapshot_latency = duration("snapshot_operation_seconds", ("operation",))
snapshot_age = duration("snapshot_restore_age_seconds", buckets=(1, 5, 10, 15, 30, 60, 120, 300, 900, 3600, 86400))
restore_events = counter("player_recovery", ("result",))
restore_latency = duration("player_recovery_seconds")
voice_events = counter("voice_connection", ("result",))
playback_start = duration("playback_start_seconds")
player_sessions = gauge("players", ("state",))
controller_operations = counter("controller_updates", ("result",))
controller_queue = gauge("controller_queue_depth")
controller_age = gauge("controller_queue_oldest_seconds")
node_health = gauge("lavalink_connected", ("node",))
node_stats_age = gauge("lavalink_stats_age_seconds", ("node",))
node_load = gauge("lavalink_load", ("node", "resource"))
node_latency = duration("lavalink_request_seconds", ("operation",))
node_operations = counter("lavalink_requests", ("operation", "result"))


@dataclass
class RestCall:
    method: str
    route: str
    completed: float
    attempts: int = 0
    status: str = "local_error"


current_call = ContextVar("vocard_rest_call", default=None)
interaction_kind = ContextVar("vocard_interaction_kind", default="unknown")
interaction_started = ContextVar("vocard_interaction_started", default=None)
background_budget = ContextVar("vocard_background_budget", default=None)


class ProgressSuperseded(Exception):
    pass


def wrap_rest(request):
    @wraps(request)
    async def wrapped(route, *args, **kwargs):
        started = time.monotonic()
        call = RestCall(route.method, route.path, started)
        token = current_call.set(call)
        try:
            result = await request(route, *args, **kwargs)
            if call.attempts == 0:
                call.status = "ok"
            if route.path == "/gateway/bot" and isinstance(result, dict):
                if limit := result.get("session_start_limit"):
                    session_remaining.set(limit["remaining"])
            return result
        except discord.HTTPException as error:
            call.status = str(error.status)
            raise
        except asyncio.CancelledError:
            call.status = "cancelled"
            raise
        finally:
            current_call.reset(token)
            rest_operations.labels(call.method, call.route, call.status).inc()
            rest_latency.labels(call.method, call.route).observe(time.monotonic() - started)
    return wrapped


def install_webhook_metrics():
    adapter = AsyncWebhookAdapter()
    adapter.request = wrap_rest(adapter.request)
    async_context.set(adapter)


def wrap_interaction(parser):
    def wrapped(data):
        kind = {2: "command", 3: "component", 4: "autocomplete", 5: "modal"}.get(data["type"], "unknown")
        token = interaction_kind.set(kind)
        started = interaction_started.set(discord.utils.snowflake_time(int(data["id"])).timestamp())
        try:
            return parser(data)
        finally:
            interaction_kind.reset(token)
            interaction_started.reset(started)
    return wrapped


def discord_trace(get_budget=None):
    trace = aiohttp.TraceConfig()

    @trace.on_request_start.append
    async def on_start(session, context, request):
        if background := background_budget.get():
            budget, current = background
            await budget.wait()
            if not current():
                raise ProgressSuperseded
        context.started = time.monotonic()
        call = current_call.get()
        context.call = call
        if call:
            stage = "retry" if call.attempts else "initial"
            rest_wait.labels(call.method, call.route, stage).observe(max(0, context.started - call.completed))
            call.attempts += 1

    def record(context, status):
        if call := getattr(context, "call", None):
            call.completed = time.monotonic()
            call.status = status
            rest_attempts.labels(call.method, call.route, status).inc()
            attempt_latency.labels(call.method, call.route).observe(call.completed - context.started)

    @trace.on_request_end.append
    async def on_end(session, context, request):
        response = request.response
        record(context, str(response.status))
        call = context.call
        if not call:
            return
        if response.status == 429:
            headers = response.headers
            scope = "global" if headers.get("X-RateLimit-Global", "").lower() == "true" else headers.get("X-RateLimit-Scope")
            if scope not in {"global", "shared", "user"}:
                scope = "unknown"
            rest_limits.labels(call.method, call.route, scope).inc()
            try:
                seconds = max(0, float(headers["Retry-After"]))
            except (KeyError, ValueError):
                pass
            else:
                retry_after.labels(scope).observe(seconds)
                if scope == "global" and get_budget and (budget := get_budget()):
                    await budget.block(seconds)
        if 200 <= response.status < 300 and call.route == "/interactions/{webhook_id}/{webhook_token}/callback":
            identifier = request.url.path.split("/")[-3]
            created = discord.utils.snowflake_time(int(identifier)).timestamp()
            interaction_latency.labels(interaction_kind.get()).observe(max(0, time.time() - created))

    @trace.on_request_exception.append
    async def on_error(session, context, request):
        record(context, "transport_error")

    return trace


async def start_exporter(readiness=None):
    port = int(os.getenv("VOCARD_METRICS_PORT", "0"))
    if not port:
        return None

    async def metrics(request):
        return web.Response(body=generate_latest(registry), headers={"Content-Type": "text/plain; version=0.0.4; charset=utf-8"})

    app = web.Application()
    app.router.add_get("/metrics", metrics)
    if readiness:
        async def ready(request):
            data = await readiness()
            return web.json_response(data, status=200 if data["ready"] else 503)
        app.router.add_get("/readyz", ready)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        await web.TCPSite(runner, os.getenv("VOCARD_METRICS_HOST", "127.0.0.1"), port).start()
    except Exception:
        await runner.cleanup()
        raise
    return runner
