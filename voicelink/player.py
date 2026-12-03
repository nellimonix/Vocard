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

from __future__ import annotations

import time, logging, asyncio

from math import ceil
from random import shuffle, choice
from typing import Any, Dict, List, Optional, Union, Tuple, TYPE_CHECKING
from uuid import uuid4

from aiohttp import ClientConnectionError, ClientError
from discord import (
    AllowedMentions,
    Client,
    ConnectionClosed,
    Guild,
    VoiceChannel,
    VoiceProtocol,
    Member,
    Message,
    PartialMessage,
    Interaction,
    errors,
    ChannelType
)

from discord.ext import commands

from . import events
from .config import Config
from .pool import Node, NodePool
from .diagnostics import python_trace, record
from .objects import Track, Playlist
from .filters import Filter, Filters
from .enums import SearchType, LoopType, RequestMethod
from .events import VoicelinkEvent, TrackEndEvent, TrackStartEvent, TrackExceptionEvent, TrackStuckEvent
from .exceptions import (
    DuplicateTrack,
    FilterInvalidArgument,
    FilterTagAlreadyInUse,
    NodeException,
    NodeNotAvailable,
    TrackInvalidPosition,
    VoicelinkException,
)
from .placeholders import PlayerPlaceholder
from .queue import Queue, QUEUE_TYPES
from .mongodb import MongoDBHandler
from .language import LangHandler
from .views import InteractiveController
from .views.compact_controller import CompactController, CompactIdle, CompactQueueEnd
from .utils import format_ms, dispatch_message
from .voice_status import VoiceStatusUpdater
from .snapshots import SnapshotStore, resume_position
from . import metrics

if TYPE_CHECKING:
    from .ipc import IPCClient

async def connect_channel(ctx: Union[commands.Context, Interaction], channel: VoiceChannel = None):
    texts = await LangHandler.get_lang(ctx.guild.id, "voice.connection.noChannel", "voice.connection.noPermission")
    try:
        channel = channel or (ctx.author.voice.channel if isinstance(ctx, commands.Context) else ctx.user.voice.channel)
    except:
        raise VoicelinkException(texts[0])

    check = channel.permissions_for(ctx.guild.me)
    if check.connect == False or check.speak == False:
        raise VoicelinkException(texts[1])
    limit = getattr(channel, "user_limit", 0)
    if limit and len(channel.members) >= limit and not (check.administrator or check.move_members):
        raise VoicelinkException(texts[1])

    bot = ctx.bot if isinstance(ctx, commands.Context) else ctx.client
    store = getattr(bot, "snapshots", None)
    if isinstance(store, SnapshotStore):
        async with store.guild_lock(channel.guild.id):
            if player := channel.guild.voice_client:
                if player.accepts_tracks:
                    return player
                await player.teardown()
            claim = await store.acquire(channel.guild.id)
            if not claim:
                raise VoicelinkException(LangHandler._get_lang(channel.guild.id, "common.errors.unknown"))
            try:
                player = await _connect_player(bot, channel, ctx, store=store, claim=claim)
            except (Exception, asyncio.CancelledError):
                await store.release(claim)
                raise
            player.save_snapshot()
    else:
        player = await _connect_player(bot, channel, ctx)

    if player.volume != 100:
        await player.set_volume(player.volume)

    if player.is_ipc_connected:
        await player.send_ws({"op": "createPlayer", "memberIds": [str(member.id) for member in channel.members]})

    return player

async def _connect_player(bot, channel, ctx, *, store=None, claim=None):
    settings = dict(await MongoDBHandler.get_settings(channel.guild.id))
    options = {"node": await NodePool.reserve_node()} if NodePool._balancer else {}
    player = Player(bot, channel, ctx, settings, **options)
    if store:
        store.attach(player, claim)
    try:
        return await channel.connect(cls=player)
    except (Exception, asyncio.CancelledError):
        if store and store.players.get(channel.guild.id) is player:
            del store.players[channel.guild.id]
        raise

async def get_playback_player(ctx: Union[commands.Context, Interaction]):
    player = ctx.guild.voice_client
    if player and (store := getattr(player, "_snapshot_store", None)) and store.draining:
        raise NodeNotAvailable(player.get_msg("player.errors.nodeReconnect"))
    if player and getattr(player, "_restoring_snapshot", False):
        async with player._snapshot_store.guild_lock(ctx.guild.id):
            player = ctx.guild.voice_client
    if player and not player.accepts_tracks:
        await player.teardown()
        player = ctx.guild.voice_client
    return player or await connect_channel(ctx)


class Player(VoiceProtocol):
    """The base player class for Voicelink.
       In order to initiate a player, you must pass it in as a cls when you connect to a channel.
       i.e: ```py
       await ctx.author.voice.channel.connect(cls=voicelink.Player)
       ```
    """

    def __call__(self, client: Client, channel: VoiceChannel):
        self.client: Client = client
        self.channel: VoiceChannel = channel

        return self

    def __init__(
        self,
        client: Optional[Client] = None,
        channel: Optional[VoiceChannel] = None,
        ctx: Union[commands.Context, Interaction] = None,
        settings: dict[str, Any] = None,
        *,
        node: Node = None,
    ):
        self.client: Client = client
        self._bot: Client = client
        self._ipc_client: IPCClient = self._bot.ipc_client
        self._ipc_connection: bool = False

        self.context = ctx
        self.dj: Member = ctx.user if isinstance(ctx, Interaction) else ctx.author
        self.channel: VoiceChannel = channel
        self._guild = channel.guild if channel else None

        self.settings: dict = settings
        self.joinTime: float = round(time.time())
        self._volume: int = self.settings.get('volume', 100)
        self.queue: Queue = QUEUE_TYPES.get(self.settings.get("queue_type", "queue").lower())(
            self.settings.get("max_queue", Config().max_queue),
            self.settings.get("duplicate_track", True), self.get_msg
        )

        self._node = node or NodePool.get_node()
        self._current: Optional[Track] = None
        self._filters: Filters = Filters()
        self._paused: bool = False
        self.paused_since: Optional[float] = None
        self._pause_cleanup_task: Optional[asyncio.Task[None]] = None
        self.playback_stopped = False
        self._is_connected: bool = False
        self._ping: float = 0.0
        self._track_load_failures = 0
        self._track_ready = asyncio.Event()
        self._play_attempt = None
        self._acknowledged_attempt = None

        self._position: int = 0
        self._last_position: int = 0
        self._last_update: int = 0
        self._ending_track: Optional[Track] = None

        self._voice_state: dict = {}
        self._voice_left = asyncio.Event()
        self._voice_ready = asyncio.Event()
        self._audio_ready = asyncio.Event()
        self._voice_update_lock = asyncio.Lock()
        self._voice_dispatched = None

        self.controller: Union[Message, PartialMessage] = None
        self._controller_view: Optional[InteractiveController] = None
        self._progress_edit_task: Optional[asyncio.Task[None]] = None
        self._progress_generation = 0
        self._progress_blocked_generation = None
        self._controller_retry_at: float = 0.0
        self._controller_retry_channel = None
        self._closing = False
        self._snapshot_store = None
        self._restoring_snapshot = False
        self._disconnect_task: Optional[asyncio.Task[None]] = None
        self._request_lock = asyncio.Lock()
        self._advance_lock = asyncio.Lock()
        self._migration_lock = asyncio.Lock()
        self._migrating_task = None
        self._updating: bool = False

        self.pause_votes = set()
        self.resume_votes = set()
        self.skip_votes = set()
        self.previous_votes = set()
        self.shuffle_votes = set()
        self.stop_votes = set()

        self._ph = PlayerPlaceholder(client, self)
        self._logger: Optional[logging.Logger] = self._node._logger
        self._voice_status_updater = VoiceStatusUpdater(self._logger)
        self._inactive_cleanup_task: Optional[asyncio.Task[None]] = None
        self.inactive_cleanup_at: Optional[int] = None

    def __repr__(self):
        return (
            f"<Voicelink.player bot={self.bot} guildId={self.guild.id} "
            f"is_connected={self.is_connected} is_playing={self.is_playing}>"
        )

    @property
    def position(self) -> float:
        """Property which returns the player's position in a track in milliseconds"""
        if not self.is_playing or not self._current:
            return 0

        if self.is_paused:
            return min(self._last_position, self._current.length)

        difference = (time.time() * 1000) - self._last_update
        position = self._last_position + difference

        if position > self._current.length:
            return 0

        return min(position, self._current.length)

    @property
    def is_playing(self) -> bool:
        """Property which returns whether or not the player is actively playing a track."""
        return self._is_connected and self._current is not None

    @property
    def is_connected(self) -> bool:
        """Property which returns whether or not the player is connected"""
        return self._is_connected

    @property
    def accepts_tracks(self) -> bool:
        return (
            not self._closing and self.channel is not None and self.guild.voice_client is self
            and (not (store := getattr(self, "_snapshot_store", None)) or store.owns(self))
            and (not self._voice_state.get("sessionId") or getattr(self.guild.me, "voice", None) is not None)
        )

    @property
    def is_paused(self) -> bool:
        """Property which returns whether or not the player has a track which is paused or not."""
        return self._is_connected and self._paused

    @property
    def current(self) -> Optional[Track]:
        """Property which returns the currently playing track"""
        return self._current

    @property
    def node(self) -> Node:
        """Property which returns the node the player is connected to"""
        return self._node

    @property
    def guild(self) -> Guild:
        """Property which returns the guild associated with the player"""
        return self._guild

    @property
    def volume(self) -> int:
        """Property which returns the players current volume"""
        return self._volume

    @property
    def filters(self) -> Filters:
        """Property which returns the helper class for interacting with filters"""
        return self._filters

    @property
    def bot(self) -> Client:
        """Property which returns the bot associated with this player instance"""
        return self._bot

    @property
    def is_dead(self) -> bool:
        """Returns a bool representing whether the player is dead or not.
           A player is considered dead if it has been destroyed and removed from stored players.
        """
        return self.guild.id not in self._node._players

    @property
    def ping(self) -> float:
        """Calculates and returns the player's current ping in seconds."""
        return round(self._ping / 1000, 2)

    @property
    def autoplay(self) -> bool:
        """Indicates whether the player is set to autoplay."""
        return self.settings.get("autoplay", False)

    @property
    def data(self) -> dict:
        """Returns a dictionary containing the player's data."""
        return {
            "guild_id": self._guild.id,
            "channel_id": self.channel.id,
            "queue": {
                "tracks": [track.data for track in self.queue._queue],
                "position": self.queue._position,
                "repeat_mode": self.queue._repeat.current.name,
                "repeat_position": self.queue._repeat_position
            },
            "dj": self.dj.id,
            "is_paused": self.is_paused,
            "paused_since": self.paused_since,
            "position": self.position,
            "autoplay": self.autoplay
        }

    @property
    def is_ipc_connected(self) -> bool:
        """Indicates whether the Inter-Process Communication (IPC) connection is active."""
        return bool(self._ipc_client and self._ipc_client._is_connected and self._ipc_connection)

    def get_msg(self, *keys) -> Union[list[str], str]:
        """Retrieves a localized message or list of messages based on the given keys
           for the guild associated with this player.
        """
        return LangHandler._get_lang(self.settings.get("lang"), *keys)

    def required(self, leave: bool = False):
        """
        Calculates the number of votes required for a specific action in the voice channel.

        If `leave` is True and the channel has three members, the requirement adjusts to 2 votes.
        """
        if self.settings.get('disabled_vote'):
            return 0

        required = ceil((len(self.channel.members) - 1) / 2.5)
        if leave:
            required += 1

        return required

    def is_user_join(self, user: Member):
        """Checks if a user is present in the voice channel or has 'Manage Server' permission."""
        if user not in self.channel.members:
            if not user.guild_permissions.manage_guild:
                return False
        return True

    def is_privileged(self, user: Member, check_user_join: bool = True) -> bool:
        """
        Determines if a user has privileged access.

        Privileged access is granted if the user is in the bot access list,
        has 'Manage Server' permission, or meets the DJ role criteria in the settings.
        Raises an exception if `check_user_join` is True and the user is not in the channel.
        """
        if user.id in Config().bot_access_user:
            return True

        manage_perm = user.guild_permissions.manage_guild
        if check_user_join and not self.is_user_join(user):
            raise VoicelinkException(self.get_msg('voice.connection.notInChannel').format(user.mention, self.channel.mention))

        if 'dj' in self.settings and self.settings['dj']:
            return manage_perm or (self.settings['dj'] in [role.id for role in user.roles])
        return self.dj.id == user.id or manage_perm

    def build_embed(self, current_track: Track = None):
        """Builds an embed based on the current track state."""
        controller = self.settings.get("default_controller", Config().controller).get("embeds", {})
        embed_form = controller.get("active" if current_track else "inactive", {})

        return PlayerPlaceholder.build_embed(embed_form, self._ph)

    async def send(self, method: RequestMethod, query: str = None, data: Union[Dict, str] = {}) -> Dict:
        """Sends an HTTP request to the node with the given method, query, and data."""
        async with self._request_lock:
            if self._closing and method == RequestMethod.PATCH:
                return {}
            if (store := getattr(self, "_snapshot_store", None)) and (not store.owns(self) or store.draining):
                raise NodeNotAvailable(self.get_msg("player.errors.nodeReconnect"))
            if (migration := getattr(self, "_migrating_task", None)) and migration is not asyncio.current_task() and "voice" not in data:
                raise NodeNotAvailable(self.get_msg("player.errors.nodeReconnect"))
            uri = f"sessions/{self._node._session_id}/players/{self._guild.id}" + (f"?{query}" if query else "")
            try:
                async with asyncio.timeout(10):
                    return await self._node.send(method, query=uri, data=data)
            except TimeoutError as error:
                record(self._logger, "lavalink_player_request_timeout", guild=self.guild.id,
                       node=getattr(self._node, "_identifier", None), method=method.name, traceback=python_trace(error))
                raise

    async def _update_state(self, data: dict) -> None:
        """Updates the player's state based on the provided data."""
        if self._closing:
            return
        state: dict = data.get("state")
        self._last_update = time.time() * 1000
        self._is_connected = state.get("connected")
        self._last_position = state.get("position")
        self._ping = state.get("ping")
        if audio_ready := getattr(self, "_audio_ready", None):
            (audio_ready.set if self._is_connected else audio_ready.clear)()
        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) update state with data {data}")

        if self._is_connected:
            self._schedule_controller_progress()

        if self.is_ipc_connected:
            await self.send_ws({
                "op": "playerUpdate",
                "lastUpdate": self._last_update,
                "isConnected": self._is_connected,
                "lastPosition": self._last_position
            })

    async def _dispatch_voice_update(self, voice_data: Dict[str, Any] = None):
        """Dispatches a voice update to the node."""
        async with self._voice_update_lock:
            state = voice_data or self._voice_state
            event = state.get("event") or {}
            if self._closing or not self.channel or not state.get("sessionId") or not event.get("token") or not event.get("endpoint"):
                return

            data = {
                "token": event["token"],
                "endpoint": event["endpoint"],
                "sessionId": state["sessionId"],
                "channelId": str(self.channel.id),
            }
            voice = (self.node, self.node._session_id, data)
            if self._voice_dispatched == voice:
                return
            self._voice_ready.clear()
            for attempt in range(2):
                if self._closing:
                    return
                try:
                    response = await self.send(method=RequestMethod.PATCH, data={"voice": data})
                except (ClientError, TimeoutError):
                    if attempt:
                        metrics.voice_events.labels("error").inc()
                        self._logger.warning("Lavalink did not acknowledge the voice update")
                else:
                    self._voice_dispatched = voice
                    self._voice_ready.set()
                    metrics.voice_events.labels("accepted").inc()
                    if (audio_ready := getattr(self, "_audio_ready", None)) and isinstance(response, dict) and response.get("state", {}).get("connected"):
                        audio_ready.set()
                    return

    async def on_voice_server_update(self, data: dict):
        """Handles a voice server update event."""
        if not data.get("endpoint"):
            self._voice_dispatched = None
            self._voice_ready.clear()
        self._voice_state.update({"event": data})
        await self._dispatch_voice_update(self._voice_state)

    async def on_voice_state_update(self, data: dict):
        """Handles a voice state update event."""
        channel_id = data.get("channel_id")
        if not channel_id:
            self._voice_left.set()
        if self._closing:
            return
        if not channel_id:
            self._voice_state.clear()
            self.channel = None
            await self.teardown()
            return

        self._voice_state.update({"sessionId": data.get("session_id")})
        self.channel = self.guild.get_channel(int(channel_id))
        if self.channel and getattr(self, "_snapshot_store", None):
            self.save_snapshot()

        state = {**self._voice_state, "event": data} if data.get("token") else self._voice_state
        await self._dispatch_voice_update(state)

    async def _dispatch_event(self, data: dict):
        """Dispatches an event based on the type of event data received."""
        event_type = data.get("type") or ""
        event_class = getattr(events, event_type, None)
        if self._closing or not isinstance(event_class, type) or not issubclass(event_class, VoicelinkEvent):
            return
        if issubclass(event_class, (TrackEndEvent, TrackStartEvent, TrackExceptionEvent, TrackStuckEvent)):
            track_data = data.get("track") or {}
            attempt = (track_data.get("userData") or {}).get("yamusic_attempt")
            if attempt is not None and attempt != self._play_attempt:
                return
            if attempt is None and self.current and track_data.get("encoded") not in (None, self.current.track_id):
                return
        event = event_class(data, self)

        if isinstance(event, TrackEndEvent) and event.reason != "replaced":
            self.invalidate_progress()
            self._acknowledged_attempt = self._play_attempt
            self._current = None
            self.update_pause_timer()
            self._play_attempt = None
            if track_ready := getattr(self, "_track_ready", None):
                track_ready.set()
            if event.reason == "loadFailed":
                self.note_track_failure()
            elif event.reason == "finished":
                self._track_load_failures = 0

        if isinstance(event, TrackExceptionEvent) and event.exception.get("message") == "This content isn’t available.":
            if self._node.yt_ratelimit:
                await self._node.yt_ratelimit.flag_active_token()

        if isinstance(event, TrackStartEvent):
            self._ending_track = self._current
            self._acknowledged_attempt = self._play_attempt
            if track_ready := getattr(self, "_track_ready", None):
                track_ready.set()
            if started := getattr(self, "_play_request_started", None):
                metrics.playback_start.observe(max(0, time.time() - started))
                self._play_request_started = None
            self.save_snapshot()

        if isinstance(event, TrackEndEvent) and event.reason != "replaced":
            self.save_snapshot()

        event.dispatch(self._bot)

        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) dispatched event {event_type}.")

    def note_track_failure(self):
        self._track_load_failures += 1
        repeat = self.queue._repeat
        repeat_size = max(1, len(self.queue._queue) - self.queue._repeat_position)
        if repeat.mode == LoopType.TRACK or (repeat.mode == LoopType.QUEUE and self._track_load_failures >= repeat_size):
            repeat.set_mode(LoopType.OFF)

    async def do_next(self):
        """Processes the next track in the queue."""
        if not self.accepts_tracks or self._current or self.is_playing:
            return

        if self._paused:
            self._paused = False
            self.update_pause_timer()

        if not self.queue.is_empty:
            try:
                async with asyncio.timeout(25):
                    await self._voice_ready.wait()
            except TimeoutError:
                self._logger.warning("Playback is waiting for a Lavalink voice connection")
                await self.invoke_controller()
                return
            if not self.accepts_tracks or self._current or self.is_playing:
                return

        self.pause_votes.clear()
        self.resume_votes.clear()
        self.skip_votes.clear()
        self.previous_votes.clear()
        self.shuffle_votes.clear()
        self.stop_votes.clear()

        delayed = False
        async with self._advance_lock:
            if not self.accepts_tracks or self._current or self.is_playing:
                return
            position = self.queue._position
            track = self.queue.get()
            if track:
                selected_position = self.queue._position
                was_stopped = self.playback_stopped
                try:
                    await self.play(track, start=track.position)
                except (ClientError, TimeoutError, NodeException, NodeNotAvailable) as error:
                    if not self._closing and self.playback_stopped == was_stopped and self.queue._position == selected_position:
                        self.queue._position = position
                    self._logger.warning("Could not start queued track for guild %s: %s", self.guild.id, type(error).__name__)
                    delayed = True

        if delayed:
            await self.invoke_controller()
            return

        if not track:
            if self.autoplay and not self._track_load_failures and await self.get_recommendations():
                return await self.do_next()
            if self.queue.is_empty:
                self._schedule_inactive_cleanup_timer()
        else:
            if self.current is not track:
                return
            if track.requester and not track.requester.bot:
                self._bot.loop.create_task(MongoDBHandler.update_user(track.requester.id, {
                    "$push": {"history": {"$each": [track.track_id], "$slice": -25}}
                }))

        self.save_snapshot()
        await self.invoke_controller()
        await self.update_voice_status()

        if self.is_ipc_connected:
            await self.send_ws({
                "op": "trackUpdate",
                "currentQueuePosition": self.queue._position if track else self.queue._position + 1,
                "trackId": track.track_id if track else None,
                "isPaused": self._paused
            })

    def _stop_controller_view(self):
        Player.invalidate_progress(self)
        view = getattr(self, "_controller_view", None)
        self._controller_view = None
        if view is not None:
            view.stop()

    def _schedule_controller_progress(self):
        view = self._controller_view
        track = self.current
        now = time.monotonic()
        if (
            self._closing or self._updating or self.is_paused or track is None or track.is_stream
            or not isinstance(view, CompactController) or view.track is not track or not self.controller
            or view.is_finished() or now < view.next_progress_at
            or (self._progress_edit_task is not None and not self._progress_edit_task.done())
        ):
            return
        content = view.progress_text(track, self._last_position)
        if content == view.progress.content:
            metrics.controller_operations.labels("unchanged").inc()
            return
        if scheduler := getattr(getattr(self, "_bot", None), "progress_scheduler", None):
            if self._progress_blocked_generation == self._progress_generation:
                return
            active = sum(node.player_count for node in NodePool._nodes.values())
            interval = scheduler.interval(active)
            view.next_progress_at = now + interval * (.9 + (self.guild.id % 200) / 1000)
            scheduler.submit(self, self.controller, view)
            return
        view.next_progress_at = now + 10
        metrics.controller_operations.labels("scheduled").inc()
        self._progress_edit_task = asyncio.create_task(self._edit_controller_progress(self.controller, view, content))

    def invalidate_progress(self):
        self._progress_generation = getattr(self, "_progress_generation", 0) + 1
        if scheduler := getattr(getattr(self, "_bot", None), "progress_scheduler", None):
            scheduler.discard(self)

    def progress_is_current(self, message, view, generation):
        return (
            not self._closing and not self._updating and not self.is_paused
            and (not self._snapshot_store or self._snapshot_store.owns(self))
            and self._controller_view is view and not view.is_finished()
            and self.controller is message and self.current is view.track
            and generation == self._progress_generation and generation != self._progress_blocked_generation
        )

    async def _edit_controller_progress(self, message, view, content):
        previous = view.progress.content
        if previous == content:
            metrics.controller_operations.labels("unchanged").inc()
            return
        view.progress.content = content
        try:
            async with asyncio.timeout(5):
                await message.edit(view=view, allowed_mentions=AllowedMentions.none())
            metrics.controller_operations.labels("sent").inc()
        except (ClientError, errors.HTTPException, TimeoutError, metrics.ProgressSuperseded) as error:
            if isinstance(error, metrics.ProgressSuperseded):
                metrics.controller_operations.labels("stale").inc()
                view.progress.content = previous
                return
            metrics.controller_operations.labels("failed").inc()
            if isinstance(error, (errors.Forbidden, errors.NotFound)):
                self._progress_blocked_generation = self._progress_generation
            if view.progress.content == content:
                view.progress.content = previous
            view.next_progress_at = time.monotonic() + 60

    async def invoke_controller(self, *, keep_message=False):
        """Sends or updates the music controller message in the designated channel."""
        if getattr(self, "_closing", False) or not self.settings.get('controller', True) or self._updating or not self.channel:
            return
        if (store := getattr(self, "_snapshot_store", None)) and not store.owns(self):
            return

        target = (self.context.channel.id, self.settings.get("music_request_channel", {}).get("text_channel_id"))
        if target == getattr(self, "_controller_retry_channel", None) and time.monotonic() < getattr(self, "_controller_retry_at", 0.0):
            return

        self._controller_retry_channel = target
        self._updating = True
        view = None

        try:
            if (task := getattr(self, "_progress_edit_task", None)) and not task.cancelled():
                await asyncio.shield(task)
            if self._closing:
                return
            embed = self.build_embed(self.current)
            if getattr(getattr(self, "_bot", None), "compact_controller", False):
                view = CompactQueueEnd(self) if self.current is None and self.queue.is_empty else CompactController(self, embed)
                content = None
                edit = {"content": None, "embed": None, "attachments": [], "view": view}
            else:
                view = InteractiveController(self)
                content = embed
                edit = {"embed": embed, "view": view}
            self._stop_controller_view()
            if not self.controller:
                if request_channel_data := self.settings.get("music_request_channel"):
                    if channel := self.bot.get_channel(request_channel_data.get("text_channel_id")):
                        try:
                            self.controller = await channel.fetch_message(request_channel_data.get("controller_msg_id"))
                            await self.controller.edit(**edit)
                        except errors.NotFound:
                            self.controller = None

                # Send a new controller message if none exists
                if not self.controller:
                    self.controller = await dispatch_message(self.context, content=content, view=view, delete_after=None, requires_fetch=True)

            elif not keep_message and not getattr(self, "_restoring_snapshot", False) and not isinstance(view, CompactQueueEnd) and not await self.is_position_fresh():
                try:
                    await self.controller.delete()
                except errors.NotFound:
                    self.controller = None

                self.controller = await dispatch_message(self.context, content=content, view=view, delete_after=None, requires_fetch=True)

            else:
                try:
                    await self.controller.edit(**edit)
                except errors.NotFound:
                    self.controller = await dispatch_message(self.context, content=content, view=view, delete_after=None, requires_fetch=True)

            if not self._closing:
                self._controller_view = view
                if getattr(self, "_snapshot_store", None):
                    self.save_snapshot()
            self._controller_retry_at = 0.0

        except errors.Forbidden:
            self._controller_retry_at = time.monotonic() + 300
            self._logger.warning(f"Missing permission to update the music controller on {self.guild.name}({self.guild.id})")

        except Exception as e:
            self._controller_retry_at = time.monotonic() + 300
            self._logger.error(f"Something went wrong while sending music controller to {self.guild.name}({self.guild.id})", exc_info=e)

        finally:
            if view is not None and self._controller_view is not view:
                view.stop()
            self._updating = False

    async def is_position_fresh(self):
        """Checks if the current controller message is among the most recent messages."""
        try:
            async for message in self.context.channel.history(limit=5):
                if message.id == self.controller.id:
                    return True
        except:
            pass

        return False

    async def teardown(self):
        """Cleans up the player and associated resources."""
        if self._closing:
            await self.disconnect()
            return
        self._closing = True
        store = getattr(self, "_snapshot_store", None)
        was_owner = not store or store.owns(self)
        self._stop_controller_view()
        ended_at = round(time.time())
        await self.destroy()
        played_time = round(max(0, ended_at - self.joinTime) / 60, 2)
        MongoDBHandler.queue_player_shutdown(self.guild.id, ended_at, played_time)

        if self.is_ipc_connected and self.guild.voice_client is None:
            try:
                async with asyncio.timeout(5):
                    await self.send_ws({"op": "playerClose"})
            except (ClientConnectionError, TimeoutError):
                self._logger.warning("IPC did not confirm player shutdown for guild %s", self.guild.id)
            except Exception:
                self._logger.exception("Failed to notify IPC about player shutdown")

        if self.controller is None or not was_owner:
            return
        try:
            if (task := getattr(self, "_progress_edit_task", None)) and not task.cancelled():
                await asyncio.shield(task)
            async with asyncio.timeout(5):
                if self.controller.id == self.settings.get("music_request_channel", {}).get("controller_msg_id"):
                    if self.guild.voice_client is not None:
                        return
                    embed = self.build_embed()
                    if getattr(getattr(self.controller, "flags", None), "components_v2", False) is True:
                        view = CompactIdle(embed, self.get_msg("player.errors.noTrackPlaying"))
                        await self.controller.edit(content=None, embed=None, attachments=[], view=view)
                    else:
                        await self.controller.edit(embed=embed, view=None)
                else:
                    await self.controller.delete()
        except (errors.NotFound, errors.Forbidden):
            pass
        except Exception:
            self._logger.exception("Failed to clear the player controller")

    async def get_tracks(
        self,
        query: str,
        *,
        requester: Member,
        search_type: SearchType = None
    ) -> Union[List[Track], Playlist]:
        """Fetches tracks from the node's REST api to parse into Lavalink.

        You can also pass in a discord.py Context object to get a
        Context object on any track you search.
        """
        if not search_type:
            search_type = Config().search_platform

        return await NodePool.load_tracks(query, requester=requester, node=self._node, search_type=search_type)

    async def connect(self, *, timeout: float, reconnect: bool, self_deaf: bool = True, self_mute: bool = False):
        """Connects the player to a voice channel."""
        if self._closing:
            return
        await self.guild.change_voice_state(channel=self.channel, self_deaf=True, self_mute=self_mute)
        if self._closing:
            return
        self._node._players[self.guild.id] = self
        self._is_connected = True

        if self.channel:
            self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been connected to {self.channel.name}({self.channel.id}).")

    async def stop(self, *, unpause: bool = False):
        """Stops the currently playing track."""
        self.invalidate_progress()
        self._current = None
        data = {'encodedTrack': None}
        if unpause:
            data['paused'] = False
        await self.send(method=RequestMethod.PATCH, data=data)
        if unpause:
            self._paused = False
        if self._current is None:
            self.update_pause_timer()
        self.save_snapshot()

    async def stop_playback(self):
        track = self.current
        if track is None and self.queue.is_empty:
            return
        self.playback_stopped = True
        try:
            if track is not None:
                await self.stop(unpause=True)
        except (Exception, asyncio.CancelledError):
            self.playback_stopped = False
            if self._current is None:
                self._current = track
                self.update_pause_timer()
            raise
        self.queue.clear()
        self._schedule_inactive_cleanup_timer()
        await self.invoke_controller()
        await self.update_voice_status()

    async def disconnect(self, *, force: bool = False):
        """Disconnects the player from voice."""
        self._closing = True
        self._cancel_pause_timer()
        self._voice_ready.set()
        if self._disconnect_task is None:
            self._disconnect_task = asyncio.create_task(self._disconnect())
        await asyncio.shield(self._disconnect_task)

    async def _disconnect(self):
        self._stop_controller_view()
        self._cancel_inactive_cleanup_timer()
        guild = self.guild
        store = getattr(self, "_snapshot_store", None)
        try:
            if store:
                await store.detach(self)
            if not store or store.owns(self):
                await self._remove_node_player()
            elif self._node.players.get(guild.id) is self:
                self._node.players.pop(guild.id, None)
        finally:
            try:
                if guild.voice_client is self and self.channel is not None and (not store or store.owns(self)):
                    known_session = bool(self._voice_state.get("sessionId"))
                    if not known_session or getattr(guild.me, "voice", None) is not None:
                        try:
                            async with asyncio.timeout(5):
                                await guild.change_voice_state(channel=None)
                                if known_session:
                                    await self._voice_left.wait()
                        except (TimeoutError, ClientConnectionError, ConnectionClosed):
                            self._logger.warning("Discord did not confirm voice disconnect for guild %s", guild.id)
            finally:
                self._is_connected = False
                self._voice_state.clear()
                if guild.voice_client is self:
                    if self.channel:
                        self.cleanup()
                    else:
                        self.client._connection._remove_voice_client(guild.id)
                self.channel = None
                await self._voice_status_updater.close()
                if store:
                    await store.disconnected(self)

    async def _remove_node_player(self):
        node = self._node
        guild_id = self.guild.id
        session_id = node._session_id
        if node.players.get(guild_id) is not self:
            return
        async with self._request_lock:
            try:
                for attempt in range(2):
                    voice_client = self.guild.voice_client
                    if (
                        not session_id or node._session_id != session_id or node.players.get(guild_id) is not self
                        or (voice_client is not self and getattr(voice_client, "node", None) is node)
                    ):
                        return
                    try:
                        async with asyncio.timeout(5):
                            await node.send(RequestMethod.DELETE, f"sessions/{session_id}/players/{guild_id}")
                        return
                    except (ClientError, NodeException, NodeNotAvailable, TimeoutError):
                        if attempt == 1:
                            self._logger.exception("Failed to remove player from Lavalink")
            finally:
                if node.players.get(guild_id) is self:
                    node.players.pop(guild_id)

    async def destroy(self):
        """Disconnects and destroys the player."""
        await self.disconnect()

    async def play(
        self,
        track: Track,
        *,
        start: int = 0,
        end: int = 0,
        ignore_if_playing: bool = False,
        paused: bool = False,
    ) -> Track:
        """Plays a track."""
        if not self._node:
            return track

        attempt = uuid4().hex
        data = {
            "track": {"encoded": track.track_id, "userData": {"yamusic_attempt": attempt}},
            "position": int(start or 0)
        }
        if paused:
            data["paused"] = True

        if end or track.end_time:
            data["endTime"] = int(end or track.end_time)

        previous = self._current, self._play_attempt, self.playback_stopped, self._paused
        self.invalidate_progress()
        self._current, self._play_attempt = track, attempt
        if track_ready := getattr(self, "_track_ready", None):
            previous_ready = track_ready.is_set()
            track_ready.clear()
        self._play_request_started = metrics.interaction_started.get()
        self.playback_stopped = False
        self._paused = paused
        try:
            response = await self.send(method=RequestMethod.PATCH, query=f"noReplace={ignore_if_playing}", data=data)
        except (Exception, asyncio.CancelledError) as error:
            confirmed = self._acknowledged_attempt == attempt and isinstance(error, (ClientError, TimeoutError))
            if not confirmed:
                if self._play_attempt == attempt and self._current is track:
                    self._current, self._play_attempt, self.playback_stopped, self._paused = previous
                    self.update_pause_timer()
                raise
        else:
            if ignore_if_playing and self._play_attempt == attempt and isinstance(response, dict):
                playing = response.get("track") or {}
                playing_attempt = (playing.get("userData") or {}).get("yamusic_attempt")
                if previous[0] and playing.get("encoded") == previous[0].track_id and playing_attempt != attempt:
                    self._current, self._play_attempt, self.playback_stopped, self._paused = previous
                    if track_ready and previous_ready:
                        track_ready.set()
                    self.update_pause_timer()
                    return track
        if self._play_attempt == attempt:
            self.update_pause_timer()
            self._last_position = int(start or 0)
            self._last_update = time.time() * 1000
            self.save_snapshot()
        if self._node.yt_ratelimit:
            await self._node.yt_ratelimit.handle_request()

        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) playing {track.title} from uri {track.uri} with a length of {track.length}")
        return track

    def _validate_time(self, track: Track, start_time: int, end_time: int) -> None:
        """Validates the start and end times for a track."""
        if start_time or end_time:
            if not end_time:
                end_time = track.length

            if start_time >= end_time:
                raise VoicelinkException(self.get_msg("time.invalidStartTime"))

            track_length = track.length
            if not 0 <= start_time <= track_length:
                raise VoicelinkException(self.get_msg("time.invalidStartTime", format_ms(track_length)))
            if not 0 <= end_time <= track_length:
                raise VoicelinkException(self.get_msg("time.invalidEndTime", format_ms(track_length)))

            track.position = start_time
            track.end_time = end_time

    def _cancel_inactive_cleanup_timer(self) -> None:
        """Cancels the per-player inactivity cleanup timer (if any)."""
        task: Optional[asyncio.Task] = getattr(self, "_inactive_cleanup_task", None)
        if task and not task.done():
            task.cancel()
        self._inactive_cleanup_task = None
        self.inactive_cleanup_at = None

    def _schedule_inactive_cleanup_timer(self, seconds=None) -> None:
        """Schedules per-player cleanup after inactivity."""
        self._cancel_inactive_cleanup_timer()
        if seconds is None:
            seconds = Config().timer_settings.get("inactive_player_cleanup", 600)
        self.inactive_cleanup_at = int(time.time() + seconds)
        self._inactive_cleanup_task = self.bot.loop.create_task(
            self._inactive_cleanup_timer_worker(seconds)
        )
        self.save_snapshot()

    def save_snapshot(self):
        if store := getattr(self, "_snapshot_store", None):
            store.schedule(self)

    async def add_track(self, raw_tracks: Union[Track, List[Track]], *, start_time: int = 0, end_time: int = 0, at_front: bool = False, duplicate: bool = True) -> int:
        """Adds one or more tracks to the queue."""
        if not self.accepts_tracks:
            raise VoicelinkException(self.get_msg("player.errors.noPlayer"))
        tracks: List[Track] = []
        _duplicate_tracks = [] if self.queue._allow_duplicate and duplicate else [track.uri for track in self.queue._queue]
        raw_tracks = raw_tracks[0] if isinstance(raw_tracks, List) and len(raw_tracks) == 1 else raw_tracks

        try:
            if (is_list := isinstance(raw_tracks, List)):
                for track in raw_tracks:
                    if track.uri in _duplicate_tracks:
                        continue

                    self._validate_time(track, start_time, end_time)
                    self.queue.put_at_front(track) if at_front else self.queue.put(track)
                    tracks.append(track)
                    _duplicate_tracks.append(track.uri)
            else:
                if raw_tracks.uri in _duplicate_tracks:
                    raise DuplicateTrack(self.get_msg("queue.errors.duplicateTrack"))

                self._validate_time(raw_tracks, start_time, end_time)
                position = self.queue.put_at_front(raw_tracks) if at_front else self.queue.put(raw_tracks)
                tracks.append(raw_tracks)

        finally:
            if tracks:
                self._track_load_failures = 0
                if self.channel.members and len([m for m in self.channel.members if not m.bot]) > 0:
                    self._cancel_inactive_cleanup_timer()
                self.save_snapshot()
                if self.is_ipc_connected:
                    await self.send_ws({"op": "addTrack", "tracks": [track.track_id for track in tracks], "position": -1 if is_list else position}, tracks[0].requester)

                self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been added {len(tracks)} tracks into the queue.")
                return len(tracks) if is_list else position

    async def remove_track(self, index: int, index2: int = None, remove_target: Member = None, requester: Member = None) -> Dict[int, Track]:
        """Removes one or more tracks from the queue."""
        removed_tracks = self.queue.remove(index, index2, remove_target)
        if removed_tracks:
            self.save_snapshot()
        if removed_tracks and self.is_ipc_connected:
            await self.send_ws({
                "op": "removeTrack",
                "indexes": list(removed_tracks.keys()),
                "firstTrackId": list(removed_tracks.values())[0].track_id
            }, requester=requester)

        return removed_tracks

    async def seek(self, position: float, requester: Member = None) -> float:
        """Seeks to a position in the currently playing track milliseconds"""
        if not self._current:
            raise VoicelinkException("Nothing is playing right now")

        if position < 0 or position > self._current.length:
            raise TrackInvalidPosition("Seek position must be between 0 and the track length")

        self.invalidate_progress()
        await self.send(method=RequestMethod.PATCH, data={"position": position})
        self._last_position = int(position)
        self._last_update = time.time() * 1000
        self.invalidate_progress()
        self.save_snapshot()
        if getattr(self.bot, "progress_scheduler", None) and self.controller:
            await self.invoke_controller(keep_message=True)
        if self.is_ipc_connected:
            await self.send_ws({"op": "updatePosition", "position": position}, requester)

        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been seeking to {position}.")
        return self._position

    async def set_pause(self, pause: bool, requester: Member = None) -> bool:
        """Sets the pause state of the currently playing track."""

        position = self.position
        self.invalidate_progress()
        self.pause_votes.clear() if pause else self.resume_votes.clear()
        response = await self.send(method=RequestMethod.PATCH, data={"paused": pause})
        if isinstance(response, dict) and isinstance(confirmed := (response.get("state") or {}).get("position"), int):
            position = confirmed
        self._paused = pause
        self.update_pause_timer()
        self.invalidate_progress()
        self._last_position = int(position)
        self._last_update = time.time() * 1000
        self.save_snapshot()

        if self.is_ipc_connected:
            await self.send_ws({"op": "updatePause", "pause": pause}, requester)

        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been {'paused' if pause else 'resumed'}.")
        return self._paused

    def _cancel_pause_timer(self) -> None:
        if self._pause_cleanup_task is not None:
            self._pause_cleanup_task.cancel()
            self._pause_cleanup_task = None

    def update_pause_timer(self, *, since: Optional[float] = None) -> None:
        if not self._paused or self.current is None:
            self.paused_since = None
        elif since is not None and since != self.paused_since:
            self._cancel_pause_timer()
            self.paused_since = since
        elif self.paused_since is None:
            self.paused_since = time.time()
        if self.paused_since is None or self.settings.get("24/7") or self._closing or self._restoring_snapshot:
            self._cancel_pause_timer()
        elif self._pause_cleanup_task is None:
            delay = max(0, self.paused_since + 3600 - time.time())
            self._pause_cleanup_task = asyncio.create_task(self._leave_after_pause(delay))

    async def _leave_after_pause(self, delay: float) -> None:
        try:
            await asyncio.sleep(delay)
            async with self._advance_lock, self._request_lock:
                if self._closing or not self._paused or self.current is None or self.settings.get("24/7"):
                    return
                if self.guild.voice_client is not self or self.node.players.get(self.guild.id) is not self:
                    return
                if self._snapshot_store and (self._snapshot_store.draining or not self._snapshot_store.owns(self)):
                    return
            self._pause_cleanup_task = None
            await self.teardown()
        except Exception:
            self._logger.exception("Failed to clean up paused player for guild %s", self.guild.id)
        finally:
            if self._pause_cleanup_task is asyncio.current_task():
                self._pause_cleanup_task = None

    async def set_volume(self, volume: int, requester: Member = None) -> int:
        """Sets the volume of the player as an integer. Lavalink accepts values from 0 to 500."""
        await self.send(method=RequestMethod.PATCH, data={"volume": volume})
        self._volume = volume
        self.save_snapshot()

        if self.is_ipc_connected:
            await self.send_ws({"op": "updateVolume", "volume": volume}, requester)

        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been update the volume to {volume}.")
        return self._volume

    async def shuffle(self, queue_type: str, requester: Member = None) -> None:
        """Shuffles the tracks in the specified queue or history."""
        replacement = self.queue.tracks() if queue_type == "queue" else self.queue.history()
        if len(replacement) < 3:
            raise VoicelinkException(self.get_msg('player.controls.shuffle.error'))

        shuffle(replacement)
        if queue_type == "history" and self.current and self.queue._position:
            replacement.append(self.current)
        self.queue.replace(queue_type, replacement)
        self.save_snapshot()
        self.shuffle_votes.clear()
        if self.is_ipc_connected:
            await self.send_ws({
                "op": "shuffleTrack",
                "tracks": [{"trackId": track.track_id, "requesterId": str(track.requester.id)} for track in replacement],
                "queue_type": queue_type
            }, requester)

        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been shuffled the queue.")

    async def swap_track(self, index1: int, index2: int, requester: Member = None) -> Tuple[Track, Track]:
       """Swaps two tracks in the queue at the specified indices."""
       track1, track2 = self.queue.swap(index1, index2)
       self.save_snapshot()
       if self.is_ipc_connected:
           await self.send_ws({
                "op": "swapTrack",
                "index1": {"index": index1, "trackId": track1.track_id},
                "index2": {"index": index2, "trackId": track2.track_id}
            }, requester)
       return track1, track2

    async def move_track(self, index: int, new_index: int, requester: Member = None) -> Optional[Track]:
        """Moves a track from its current position to a new position in the queue."""
        moved_track = self.queue.move(index, new_index)
        self.save_snapshot()

        if self.is_ipc_connected:
            await self.send_ws({"op": "moveTrack", "movedTrack": {"index": index, "trackId": moved_track.track_id}, "newIndex": new_index}, requester)

        return moved_track

    async def set_repeat(self, mode: LoopType = None, requester: Member = None) -> LoopType:
        """Sets the repeat mode for the queue."""
        if not mode:
            mode = self.queue._repeat.next()

        if not isinstance(mode, LoopType):
            raise VoicelinkException("Invalid repeat mode.")

        self.queue._repeat.set_mode(mode)
        self.save_snapshot()

        if self.is_ipc_connected:
            await self.send_ws({"op": "repeatTrack", "repeatMode": mode.name.lower()}, requester)

        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been update the repeat mode to {mode.name.lower()}.")
        return mode

    async def add_filter(self, filter: Filter, requester: Member = None, fast_apply: bool = False) -> Filters:
        """Adds a filter to the player's audio stream."""
        try:
            self._filters.add_filter(filter=filter)
        except FilterTagAlreadyInUse:
            raise FilterTagAlreadyInUse(self.get_msg("effects.tagInUse"))

        payload = self._filters.get_all_payloads()
        await self.send(method=RequestMethod.PATCH, data={"filters": payload})
        self.save_snapshot()
        if fast_apply:
            await self.seek(self.position)

        if self.is_ipc_connected:
            await self.send_ws({
                "op": "updateFilter",
                "filter": {"tag": filter.tag, "scope": filter.scope, "payload": filter.payload},
                "type": "add"
            }, requester)

        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been applied a {filter.tag} filter.")
        return self._filters

    async def clear_queue(self, queue_type: str, requester: Member = None) -> None:
        """Clears the queue or the history of tracks."""
        queue_type = queue_type.lower()
        if queue_type == 'history':
            self.queue.history_clear(self.is_playing)
        elif queue_type == "queue":
            self.queue.clear()
        self.save_snapshot()

        if self.is_ipc_connected:
            await self.send_ws({
                "op": "clearQueue",
                "queueType": queue_type
            }, requester)

    async def remove_filter(self, filter_tag: str, requester: Member = None, fast_apply: bool = False) -> Filters:
        self._filters.remove_filter(filter_tag=filter_tag)
        payload = self._filters.get_all_payloads()
        await self.send(method=RequestMethod.PATCH, data={"filters": payload})
        self.save_snapshot()
        if fast_apply:
            await self.seek(self.position)

        if self.is_ipc_connected:
            await self.send_ws({
                "op": "updateFilter",
                "filter": {"tag": filter_tag},
                "type": "remove"
            }, requester)

        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been removed a {filter_tag} filter.")
        return self._filters

    async def reset_filter(self, *, requester: Member = None, fast_apply=False) -> None:
        """Resets all filters applied to the player's audio stream."""
        if not self._filters:
            raise FilterInvalidArgument("You must have filters applied first in order to use this method.")

        self._filters.reset_filters()
        await self.send(method=RequestMethod.PATCH, data={"filters": {}})
        self.save_snapshot()
        if fast_apply:
            await self.seek(self.position)

        if self.is_ipc_connected:
            await self.send_ws({
                "op": "updateFilter",
                "type": "reset"
            }, requester)

        self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been removed all filters.")

    async def change_node(self, identifier: str = None, *, exclude=None, target=None) -> None:
        async with self._migration_lock, self._advance_lock:
            if not self.accepts_tracks:
                return
            if exclude is not None and self.node is not exclude:
                return
            original = self.node
            current = self.current
            paused = self._paused
            position = resume_position(current, self.position or self._last_position) if current else 0
            node = target or await NodePool.reserve_node(
                identifier=identifier, source=current.source if current else None, exclude=exclude or original,
            )
            self.invalidate_progress()
            self._migrating_task = asyncio.current_task()
            guild_id = self.guild.id
            try:
                if node is not original:
                    if original._available:
                        await self._remove_node_player()
                    else:
                        original._players.pop(guild_id, None)
                        original.retired_players[guild_id] = original._session_id
                self._node = node
                node._players[guild_id] = self
                self._voice_dispatched = None
                self._voice_ready.clear()
                self._audio_ready.clear()
                self._is_connected = False
                await self._dispatch_voice_update(self._voice_state)
                async with asyncio.timeout(12):
                    await self._voice_ready.wait()
                    await self._audio_ready.wait()
                await self.send(RequestMethod.PATCH, data={
                    "volume": self.volume, "paused": paused, "filters": self.filters.get_all_payloads(),
                })
                if current:
                    await self.play(current, start=position, paused=paused)
                self.save_snapshot()
            except (Exception, asyncio.CancelledError):
                if node is not original:
                    if node._available:
                        await self._remove_node_player()
                    else:
                        node._players.pop(guild_id, None)
                        node.retired_players[guild_id] = node._session_id
                    self._node = original
                    if not self._closing:
                        original._players[guild_id] = self
                        original.retired_players.pop(guild_id, None)
                self._last_position = position
                raise
            finally:
                self._migrating_task = None
        await self.invoke_controller(keep_message=True)

    async def get_recommendations(self, *, track: Optional[Track] = None) -> bool:
        """Fetches and adds recommended tracks based on the provided track or recent history."""
        if not track:
            try:
                track = choice(self.queue.history(incTrack=True)[-5:])
            except IndexError:
                return False

        tracks = await track.get_recommendations(self._node)
        if tracks:
            await self.add_track(tracks, duplicate=False)

            self._logger.debug(f"Player in {self.guild.name}({self.guild.id}) has been requested recommendations.")
            return True
        return False

    async def update_voice_status(self, remove_status: bool = False) -> None:
        updater = self._voice_status_updater
        if remove_status:
            await updater.close()
            return
        template = self.settings.get("stage_announce_template", Config().voice_status_template)
        if not template or not self.channel or self._closing or self.channel.type != ChannelType.voice:
            return

        try:
            rv = {key: func() if callable(func) else func for key, func in self._ph.variables.items()}
            status = self._ph.replace(text=template, variables=rv)
            updater.update(self.channel, status)

        except Exception as e:
            self._logger.error(
                f"Failed to update voice status in channel '{self.channel.name}' "
                f"({self.channel.id}) for guild '{self.channel.guild}' "
                f"({self.channel.guild.id})",
                exc_info=e
            )

    async def send_ws(self, payload, requester: Member = None):
        """Sends a WebSocket payload to the bot's IPC (Inter-Process Communication) system."""
        payload['guildId'] = str(self.guild.id)
        if requester:
            payload['requesterId'] = str(requester.id)
        await self._ipc_client.send(payload)

    async def _inactive_cleanup_timer_worker(self, seconds: int) -> None:
        try:
            await asyncio.sleep(seconds)
            if not self._guild or not self._node:
                return
            if self._guild.id not in self._node._players:
                return

            members = self.channel.members if self.channel else []
            has_listeners = any(not m.bot and m.voice and not m.voice.self_deaf for m in members)
            if has_listeners and (self.is_playing or not self.queue.is_empty):
                return

            self._inactive_cleanup_task = None
            self.inactive_cleanup_at = None

            if self.settings.get("24/7", False):
                if not self.is_paused:
                    await self.set_pause(True)
            else:
                await self.teardown()
        except asyncio.CancelledError:
            return
        except Exception as e:
            # Logger is best-effort; timer cleanup should never crash the loop.
            try:
                guild_id = self._guild.id if self._guild else "unknown"
            except Exception:
                guild_id = "unknown"
            if self._logger:
                self._logger.error(
                    f"Inactive cleanup timer failed for guild {guild_id}",
                    exc_info=e
                )
