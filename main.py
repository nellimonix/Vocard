"""MIT License

Copyright (c) 2023 - present Vocard Development

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
"""

import discord
import asyncio
import json
import signal
import time
import sys
import os
import aiohttp
from yarl import URL
import update
import logging
import function as func

from discord.ext import commands
from logging.handlers import TimedRotatingFileHandler
from voicelink import Config, LangHandler, MongoDBHandler, IPCClient, NodePool, TrackLoadError, VoicelinkException, metrics
from voicelink.utils import dispatch_message, is_expired_interaction_error, track_load_error_text
from voicelink.diagnostic_alerts import DiscordDiagnostics
from voicelink.diagnostics import python_trace, record
from voicelink.snapshots import SnapshotStore
from voicelink.recovery import PlayerRecovery
from voicelink.progress import ProgressScheduler
from voicelink.shards import GatewayCoordinator, ShardPlan, startup_timeout
from voicelink.balancing import NodeBalancer

class Translator(discord.app_commands.Translator):
    MISSING_TRANSLATOR: dict[str, list[str]] = {}

    async def load(self):
        func.logger.info("Loaded Translator")

    async def unload(self):
        func.logger.info("Unload Translator")

    async def translate(
        self,
        string: discord.app_commands.locale_str,
        locale: discord.Locale,
        context: discord.app_commands.TranslationContext
    ) -> str | None:
        locale_key = str(locale).upper()
        key = string.extras.get("key", string.message)
        local_translations = LangHandler._local_langs.get(locale_key, {})
        translated_text = local_translations.get(key)
        if translated_text is not None:
            return translated_text

        fallback = LangHandler._local_langs.get("EN-US", {}).get(key)
        if fallback is not None:
            return fallback

        if "." in key and key.isascii():
            missing = self.MISSING_TRANSLATOR.setdefault(locale_key, [])
            if key not in missing:
                missing.append(key)

        return None

class Vocard(commands.AutoShardedBot):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, http_trace=metrics.discord_trace(self.progress_budget), enable_debug_events=True, **kwargs)
        self.http.request = metrics.wrap_rest(self.http.request)
        parsers = self._connection.parsers
        parsers["INTERACTION_CREATE"] = metrics.wrap_interaction(parsers["INTERACTION_CREATE"])

        self.ipc_client: IPCClient
        self.compact_controller = True
        self.compact_app_emojis: dict[str, int] = {}
        self._discord_diagnostics = None
        self.snapshots = None
        self.player_recovery = None
        self._vocard_close = None
        self._metrics_server = None
        self._metrics_task = None
        self._ready_shards = set()
        self._started_at = None
        self._startup_observed = False
        self.progress_scheduler = None
        self.gateway_coordinator = None
        self._mongodb_ready = False
        self._setup_finished = False

    def progress_budget(self):
        return self.progress_scheduler.budget if self.progress_scheduler else None

    def dispatch(self, event, /, *args, **kwargs):
        if event == "socket_raw_send":
            opcode = json.loads(args[0]).get("op")
            if opcode in (2, 6):
                metrics.gateway_events.labels("identify" if opcode == 2 else "resume").inc()
                if opcode == 2 and not self.gateway_coordinator:
                    metrics.session_remaining.dec()
        super().dispatch(event, *args, **kwargs)

    async def on_message(self, message: discord.Message, /) -> None:
        # Ignore messages from bots or DMs
        if message.author.bot or not message.guild:
            return False

        if not self.intents.message_content:
            return

        # Check if the bot is directly mentioned
        if message.content.strip() == self.user.mention and not message.mention_everyone:
            prefix = await self.command_prefix(self, message)
            if not prefix:
                return await message.channel.send(await LangHandler.get_lang(message.guild.id, "noPrefixSet"))
            text = await LangHandler.get_lang(message.guild.id, "myPrefix")
            return await message.channel.send(text.format(prefix))

        # Fetch guild settings and check if the mesage is in the music request channel
        settings = await MongoDBHandler.get_settings(message.guild.id)
        if settings and (request_channel := settings.get("music_request_channel")):
            if message.channel.id == request_channel.get("text_channel_id"):
                ctx = await self.get_context(message)
                try:
                    if not ctx.prefix:
                        cmd = self.get_command("play")
                        if message.content:
                            await cmd(ctx, query=message.content)

                        elif message.attachments:
                            for attachment in message.attachments:
                                await cmd(ctx, query=attachment.url)

                except TrackLoadError as error:
                    await dispatch_message(ctx, await track_load_error_text(message.guild.id, error), ephemeral=True)
                except Exception as e:
                    await dispatch_message(ctx, str(e), ephemeral=True)

                finally:
                    await message.delete()

        await self.process_commands(message)

    async def setup_hook(self) -> None:
        self._started_at = time.monotonic()
        metrics.install_webhook_metrics()
        self._metrics_server = await metrics.start_exporter(self.readiness)
        self._metrics_task = asyncio.create_task(self._collect_metrics())
        destination = bot_config.logging.get("discord") or {}
        if destination.get("guild_id") and destination.get("channel_id"):
            self._discord_diagnostics = DiscordDiagnostics(
                self, int(destination["guild_id"]), int(destination["channel_id"]),
                yandex_music_tokens=destination.get("yandex_music_tokens"),
                plus_mention_user_id=int(destination.get("plus_mention_user_id") or 0),
            )
            self._discord_diagnostics.start()
        if self.application_id is not None:
            try:
                self.compact_app_emojis = {emoji.name: emoji.id for emoji in await self.fetch_application_emojis()}
            except discord.HTTPException:
                func.logger.warning("Could not load application emojis for the compact controller")

        # Connecting to MongoDB
        await MongoDBHandler.init(bot_config.mongodb_url, bot_config.mongodb_name)
        shard_plan = os.getenv("VOCARD_SHARD_PLAN")
        if shard_plan:
            if os.getenv("VOCARD_SNAPSHOTS") != "1":
                raise RuntimeError("Shard groups require VOCARD_SNAPSHOTS=1")
            plan = ShardPlan.read(shard_plan)
            group = os.environ["VOCARD_SHARD_GROUP"]
            self.gateway_coordinator = GatewayCoordinator(
                MongoDBHandler._db[f"DiscordGateway_{self.user.id}"], self.http, plan, group, self.close,
            )
            await self.gateway_coordinator.start()
            self.shard_count = plan.count
            self.shard_ids = list(plan.groups[group])
        if shard_plan or os.getenv("VOCARD_SHARED_PROGRESS") == "1":
            collection = MongoDBHandler._db[f"DiscordBudget_{self.user.id}"]
        else:
            collection = None
        self.progress_scheduler = ProgressScheduler(collection)
        if os.getenv("VOCARD_NODE_BALANCING") == "1":
            assignments = MongoDBHandler._db[f"LavalinkAssignments_{self.user.id}"] if shard_plan else None
            NodePool._balancer = NodeBalancer(assignments)
        if os.getenv("VOCARD_SNAPSHOTS") == "1":
            self.snapshots = SnapshotStore(MongoDBHandler._db[f"PlayerSnapshots_{self.user.id}"], self)
            await self.snapshots.start()
            self.player_recovery = PlayerRecovery(self, self.snapshots)
            records = func.open_json(Config.LAST_SESSION_FILE_DIR)
            if records and await self.player_recovery.import_legacy(records):
                os.replace(Config.LAST_SESSION_FILE_DIR, Config.LAST_SESSION_FILE_DIR.with_suffix(".imported.json"))
            if not records:
                self.player_recovery.legacy_imported.set()

        # Set translator
        await self.tree.set_translator(Translator())

        # Loading all the module in `cogs` folder
        for module in os.listdir(func.ROOT_DIR + '/cogs'):
            if module.endswith('.py'):
                try:
                    await self.load_extension(f"cogs.{module[:-3]}")
                    func.logger.info(f"Loaded {module[:-3]}")
                except Exception as e:
                    func.logger.error(f"Something went wrong while loading {module[:-3]} cog.", exc_info=e)

        self.ipc_client: IPCClient = IPCClient(self, **bot_config.ipc_client)
        if bot_config.ipc_client.get("enable", False):
            try:
                await self.ipc_client.connect()
            except Exception as e:
                func.logger.error(f"Cannot connected to dashboard! - Reason: {e}")

        settings = func.open_json("settings.json")
        current_version = settings.get("version", "")
        sync_commands = not self.shard_ids or 0 in self.shard_ids
        if sync_commands and (settings.get("_synced_version") != current_version or settings.get("_synced_upstream_version") != update.__version__):
            await self.tree.sync()
            func.update_json("settings.json", {"_synced_version": current_version, "_synced_upstream_version": update.__version__})

            for locale_key, values in self.tree.translator.MISSING_TRANSLATOR.items():
                func.logger.warning(f'Missing translation for "{", ".join(values)}" in "{locale_key}"')
            self.tree.translator.MISSING_TRANSLATOR.clear()
        self._setup_finished = True

    async def launch_shards(self):
        if not self.gateway_coordinator:
            return await super().launch_shards()
        if self.is_closed():
            return
        self._connection.shard_count = self.shard_count
        self._connection.shard_ids = self.shard_ids
        for index, shard_id in enumerate(self.shard_ids):
            if self.is_closed() or not self.gateway_coordinator.owns_group:
                return
            await self.launch_shard(URL(self.gateway_coordinator.gateway), shard_id, initial=index == 0)

    async def before_identify_hook(self, shard_id, *, initial=False):
        if self.gateway_coordinator:
            await self.gateway_coordinator.identify(shard_id)
        else:
            await super().before_identify_hook(shard_id, initial=initial)

    async def readiness(self):
        expected = set(self.shard_ids or range(self.shard_count or 0))
        connected = {shard for shard, state in self.shards.items() if not state.is_closed()}
        ready = expected & connected & self._ready_shards
        recovery = self.player_recovery
        recovered = not recovery or expected.issubset(recovery.completed_shards)
        balancer = NodePool._balancer
        lavalink = any(
            node.is_connected and node._available and node._session_id
            and (not balancer or node.stats_received_at is not None
                 and time.monotonic() - node.stats_received_at <= balancer.max_age)
            for node in NodePool._nodes.values()
        )
        owner = not self.gateway_coordinator or self.gateway_coordinator.owns_group
        timeout = self.gateway_coordinator.startup_timeout if self.gateway_coordinator else startup_timeout(
            len(expected), float(os.getenv("VOCARD_MEASURED_STARTUP_SECONDS", "30")),
        )
        return {
            "ready": bool(expected and ready == expected and recovered and lavalink and self._mongodb_ready and owner
                          and self._setup_finished and self._vocard_close is None),
            "expected_shards": sorted(expected), "ready_shards": sorted(ready),
            "recovered_playback": recovered, "restored_players": len(recovery.restored_guilds) if recovery else 0,
            "lavalink": bool(lavalink), "mongodb": self._mongodb_ready,
            "startup_timeout": timeout,
        }

    async def on_ready(self):
        func.logger.info("------------------")
        func.logger.info(f"Logging As {self.user}")
        func.logger.info(f"Bot ID: {self.user.id}")
        func.logger.info("------------------")
        func.logger.info(f"Vocard Version: {update.__version__}")
        func.logger.info(f"Discord Version: {discord.__version__}")
        func.logger.info(f"Python Version: {sys.version}")
        func.logger.info("------------------")

        bot_config.client_id = self.user.id
        if not self._startup_observed and self._started_at is not None:
            self._startup_observed = True
            metrics.startup_time.observe(time.monotonic() - self._started_at)

    async def on_shard_ready(self, shard_id):
        self._ready_shards.add(shard_id)
        metrics.ready_shards.set(len(self._ready_shards))
        metrics.gateway_events.labels("ready").inc()
        func.logger.info("shard_ready shard=%s ready=%s assigned=%s", shard_id, len(self._ready_shards),
                         len(self.shard_ids) if self.shard_ids else self.shard_count)

    async def on_shard_resumed(self, shard_id):
        self._ready_shards.add(shard_id)
        metrics.ready_shards.set(len(self._ready_shards))
        metrics.gateway_events.labels("resumed").inc()

    async def on_shard_disconnect(self, shard_id):
        self._ready_shards.discard(shard_id)
        metrics.ready_shards.set(len(self._ready_shards))
        metrics.gateway_events.labels("disconnect").inc()
        if self.player_recovery:
            self.player_recovery.completed_shards.discard(shard_id)

    async def _collect_metrics(self):
        while True:
            if MongoDBHandler._db is not None:
                try:
                    async with asyncio.timeout(2):
                        await MongoDBHandler._db.command("ping")
                    self._mongodb_ready = True
                except Exception:
                    self._mongodb_ready = False
            if self.shard_count:
                metrics.assigned_shards.set(len(self.shard_ids) if self.shard_ids else self.shard_count)
            players = []
            for node in NodePool._nodes.values():
                players.extend(node.players.values())
                metrics.node_health.labels(node._identifier).set(int(node.is_connected and bool(node._available)))
                if node.stats_received_at is not None:
                    metrics.node_stats_age.labels(node._identifier).set(time.monotonic() - node.stats_received_at)
            metrics.player_sessions.labels("active").set(len(players))
            metrics.player_sessions.labels("playing").set(sum(player.is_playing and not player.is_paused for player in players))
            if self.progress_scheduler:
                self.progress_scheduler.observe_queue()
            await asyncio.sleep(5)

    async def close(self):
        if self._vocard_close is None:
            self._vocard_close = asyncio.create_task(self._close_vocard())
        await asyncio.shield(self._vocard_close)

    async def _close_vocard(self):
        if self.progress_scheduler:
            await self.progress_scheduler.close()
        if self.snapshots:
            await self.snapshots.drain()
            await asyncio.gather(*(voice.disconnect(force=True) for voice in self.voice_clients), return_exceptions=True)
        try:
            if self._discord_diagnostics is not None:
                await self._discord_diagnostics.close()
        finally:
            try:
                await super().close()
            finally:
                if self._metrics_task:
                    self._metrics_task.cancel()
                if self._metrics_server:
                    await self._metrics_server.cleanup()
                if self.gateway_coordinator:
                    await self.gateway_coordinator.stop()

    async def on_command_error(self, ctx: commands.Context, exception, /) -> None:
        if ctx.interaction and is_expired_interaction_error(exception):
            func.logger.debug("Discord interaction expired before the command response")
            return
        error = getattr(exception, 'original', exception)
        if ctx.interaction:
            error = getattr(error, 'original', error)

        if isinstance(error, (commands.CommandNotFound, aiohttp.client_exceptions.ClientOSError, discord.errors.NotFound)):
            return

        elif isinstance(error, (commands.CommandOnCooldown, commands.MissingPermissions, commands.RangeError, commands.BadArgument)):
            pass

        elif isinstance(error, (commands.MissingRequiredArgument, commands.MissingRequiredAttachment)):
            command = f"{ctx.prefix}" + (f"{ctx.command.parent.qualified_name} " if ctx.command.parent else "") + f"{ctx.command.name} {ctx.command.signature}"
            position = command.find(f"<{ctx.current_parameter.name}>") + 1
            description = f"**Correct Usage:**\n```{command}\n" + " " * position + "^" * len(ctx.current_parameter.name) + "```\n"
            if ctx.command.aliases:
                description += f"**Aliases:**\n`{', '.join([f'{ctx.prefix}{alias}' for alias in ctx.command.aliases])}`\n\n"
            description += f"**Description:**\n{ctx.command.help}\n\u200b"

            embed = discord.Embed(description=description, color=bot_config.embed_color)
            embed.set_footer(icon_url=ctx.me.display_avatar.url, text=f"More Help: {bot_config.invite_link}")
            return await ctx.reply(embed=embed)

        elif isinstance(error, TrackLoadError):
            error = await track_load_error_text(ctx.guild.id, error)

        elif not issubclass(error.__class__, VoicelinkException):
            record(func.logger, "discord_command_failed", level="error", command=ctx.command.qualified_name,
                   guild=ctx.guild.id, traceback=python_trace(exception))
            error = await LangHandler.get_lang(ctx.guild.id, "common.errors.unknown") + bot_config.invite_link

        try:
            return await ctx.reply(error, ephemeral=True)
        except:
            pass

class CommandCheck(discord.app_commands.CommandTree):
    async def on_error(self, interaction: discord.Interaction, error: discord.app_commands.AppCommandError, /) -> None:
        if isinstance(error, discord.app_commands.CommandNotFound):
            return
        if is_expired_interaction_error(error):
            func.logger.debug("Discord interaction expired before the application command response")
            return
        command = interaction.command
        if command is None or not command._has_any_error_handlers():
            record(func.logger, "discord_application_command_failed", level="error",
                   command=command.qualified_name if command else None, guild=interaction.guild_id,
                   traceback=python_trace(error))

    async def interaction_check(self, interaction: discord.Interaction, /) -> bool:
        if interaction.type == discord.InteractionType.application_command:
            if not interaction.guild:
                await interaction.response.send_message(LangHandler._get_lang(None, "guildsOnly"), ephemeral=True)
                return False

            channel_perm = interaction.channel.permissions_for(interaction.guild.me)
            if not channel_perm.read_messages or not channel_perm.send_messages:
                await interaction.response.send_message(await LangHandler.get_lang(interaction.guild.id, "noChannelPerm"), ephemeral=True)
                return False

        return True

async def get_prefix(bot: commands.Bot, message: discord.Message) -> str:
    if not bot.intents.message_content:
        return ""
    settings = await MongoDBHandler.get_settings(message.guild.id)
    prefix = settings.get("prefix", bot_config.bot_prefix)
    return prefix if prefix is not None else ""

# Loading settings and logger
bot_config = Config(func.open_json("settings.json"))
Lang_handler = LangHandler.init()

LOG_SETTINGS = bot_config.logging
if (LOG_FILE := LOG_SETTINGS.get("file", {})).get("enable", True):
    log_path = os.path.abspath(LOG_FILE.get("path", "./logs"))
    if not os.path.exists(log_path):
        os.makedirs(log_path)

    file_handler = TimedRotatingFileHandler(filename=f'{log_path}/yamusicbot.log', encoding="utf-8", backupCount=LOG_SETTINGS.get("max_history", LOG_SETTINGS.get("max-history", 30)), when="d")
    file_handler.namer = lambda name: name.replace(".log", "") + ".log"
    file_handler.setFormatter(logging.Formatter('{asctime} [{levelname:<8}] {name}: {message}', '%Y-%m-%d %H:%M:%S', style='{'))
    logging.getLogger().addHandler(file_handler)

for log_name, log_level in LOG_SETTINGS.get("level", {}).items():
    _logger = logging.getLogger(log_name)
    _logger.setLevel(log_level)

# Setup the bot object
intents = discord.Intents.default()
intents.message_content = False
intents.members = bot_config.ipc_client.get("enable", False)
intents.voice_states = True
intents.presences = False

bot = Vocard(
    command_prefix=get_prefix,
    help_command=None,
    tree_cls=CommandCheck,
    chunk_guilds_at_startup=False,
    activity=discord.Activity(type=discord.ActivityType.listening, name="Starting..."),
    case_insensitive=True,
    intents=intents
)

async def run():
    loop = asyncio.get_running_loop()
    if os.name != "nt":
        loop.add_signal_handler(signal.SIGTERM, lambda: asyncio.create_task(bot.close()))
    async with bot:
        try:
            await bot.start(bot_config.token)
        finally:
            await bot.close()


if __name__ == "__main__":
    discord.utils.setup_logging(root=True)
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
