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

import asyncio
import logging
import os
import re
import aiohttp
from .diagnostics import lookup_report, python_trace, record, source_failure
from . import metrics
from .balancing import NodeBalancer

from discord import Client, Member
from discord.ext.commands import Bot
from typing import Dict, Optional, Union, List, TYPE_CHECKING
from urllib.parse import quote

from . import (
    __version__
)

from .enums import SearchType, TrackRecType, NodeAlgorithm
from .exceptions import (
    NodeConnectionFailure,
    NodeCreationError,
    NodeException,
    NodeHTTPError,
    NodeNotAvailable,
    NoNodesAvailable,
    TrackLoadError
)
from .objects import Playlist, Track
from .utils import ExponentialBackoff, NodeStats, NodeInfo, Ping
from .enums import RequestMethod
from .ratelimit import YTRatelimit, YTToken, STRATEGY

if TYPE_CHECKING:
    from .player import Player

URL_REGEX = re.compile(
    r"https?://(?:www\.)?.+"
)
VK_MUSIC_URL = re.compile(
    r"(?:https?://)?(?:www\.)?vk\.(?:com|ru)/"
    r"(?:audio-?\d+_-?\d+(?:_[^/?#]+)?"
    r"|music/(?:playlist|album)/-?[A-Za-z\d]+_-?[A-Za-z\d]+(?:_[^/?#]+)?"
    r"|artist/[^/?#]+"
    r"|audios\d+\?q=[^&]+&z=audio_playlist-?[A-Za-z\d]+_-?[A-Za-z\d]+(?:_[^/?#]+)?)"
    r"(?:[/?#].*)?",
    flags=re.IGNORECASE,
)
SEARCH_PREFIXES = {source.value for source in SearchType}
RECOMMENDATION_PREFIXES = {
    source.value.partition(":")[0] for source in TrackRecType
    if source is not TrackRecType.VK_MUSIC and not source.value.startswith("https://")
}

NODE_VERSION = "v4"
_logger = logging.getLogger("vocard.lavalink")
_YANDEX_MUSIC_URL = re.compile(r"https?://(?:www\.)?music\.yandex\.(?:ru|com|kz|by)(?:[/:?#]|$)", re.IGNORECASE)


def track_identifier(query):
    query = query.strip()
    prefix, separator, term = query.partition(":")
    prefix = prefix.lower()
    if VK_MUSIC_URL.fullmatch(query):
        return query, "vkmusic"
    if URL_REGEX.match(query):
        return query, "yandexmusic" if _YANDEX_MUSIC_URL.match(query) else None
    if separator:
        if prefix == "vkrec":
            return None, None
        if prefix in RECOMMENDATION_PREFIXES:
            return query, "yandexmusic" if prefix == "ymrec" else None
        if prefix in SEARCH_PREFIXES:
            query = term.strip()
    return (f"{SearchType.YANDEX_MUSIC}:{query}", "yandexmusic") if query else (None, None)


class Node:
    """The base class for a node.
       This node object represents a Lavalink node.
    """

    def __init__(
        self,
        *,
        pool,
        bot: Bot,
        host: str,
        port: int,
        password: str,
        identifier: str,
        secure: bool = False,
        heartbeat: int = 30,
        yt_ratelimit: dict = None,
        session: Optional[aiohttp.ClientSession] = None,
        resume_key: Optional[str] = None,
        logger: Optional[logging.Logger] = None
    ):
        self._bot: Bot = bot
        self._host: str = host
        self._port: int = port
        self._pool: NodePool = pool
        self._password: str = password
        self._identifier: str = identifier
        self._heartbeat: int = heartbeat
        self._secure: bool = secure
        self._logger: Optional[logging.Logger] = logger
        self._stats: Optional[NodeStats] = None
        self.stats_received_at = None
        self.load_cpu = 0.0
        self.load_deficit = 0.0
        self.load_latency = 0.0
        self._stats_task = None
        self._failover_task = None
        self.retired_players = {}

        self._websocket_uri: str = f"{'wss' if self._secure else 'ws'}://{self._host}:{self._port}/" + NODE_VERSION + "/websocket"
        self._rest_uri: str = f"{'https' if self._secure else 'http'}://{self._host}:{self._port}"

        self._session: aiohttp.ClientSession = session or aiohttp.ClientSession()
        self._websocket: aiohttp.ClientWebSocketResponse = None
        self._task: asyncio.Task = None

        self.resume_key: str = resume_key or str(os.urandom(8).hex())
        self._session_id: str = None
        self.resumed = False
        self._available: bool = None

        self._headers: Dict[str, str] = {
            "Authorization": self._password,
            "User-Id": str(bot.user.id),
            "Client-Name": f"Voicelink/{__version__}",
        }

        self._players: Dict[int, Player] = {}
        self._info: Optional[NodeInfo] = None

        self.yt_ratelimit: Optional[YTRatelimit] = STRATEGY.get(yt_ratelimit.get("strategy"))(self, yt_ratelimit) if yt_ratelimit and yt_ratelimit.get("tokens") else None

        self._bot.add_listener(self._update_handler, "on_socket_response")

    def __repr__(self):
        return (
            f"<Voicelink.node ws_uri={self._websocket_uri} rest_uri={self._rest_uri} "
            f"player_count={len(self._players)}>"
        )

    def get_player(self, guild_id: int) -> Optional[Player]:
        """Takes a guild ID as a parameter. Returns a voicelink Player object."""
        return self._players.get(guild_id, None)

    @property
    def is_connected(self) -> bool:
        """"Property which returns whether this node is connected or not"""
        return self._websocket is not None and not self._websocket.closed


    @property
    def stats(self) -> NodeStats:
        """Property which returns the node stats."""
        return self._stats

    def supports(self, source):
        return bool(self._info and source.casefold() in self._info.sources)

    def publish_stats(self, payload):
        previous = self._stats
        self._stats = NodeStats(payload)
        fresh = previous is None or self._stats.uptime < previous.uptime
        cpu = max(self._stats.cpu_process_load, self._stats.cpu_system_load)
        self.load_cpu = cpu if fresh else .7 * self.load_cpu + .3 * cpu
        if self._stats.frame_deficit is not None:
            self.load_deficit = self._stats.frame_deficit if fresh else .7 * self.load_deficit + .3 * self._stats.frame_deficit
        elif fresh:
            self.load_deficit = 0.0
        self.stats_received_at = asyncio.get_running_loop().time()
        values = {
            "playing": self._stats.players_active, "players": self._stats.players_total,
            "cpu": self.load_cpu, "memory": self._stats.used / max(1, self._stats.reservable or self._stats.allocated),
            "frame_deficit": self.load_deficit, "rest_seconds": self.load_latency,
        }
        for resource, value in values.items():
            metrics.node_load.labels(self._identifier, resource).set(value)

    async def refresh_stats(self):
        if not self._available:
            return
        started = asyncio.get_running_loop().time()
        try:
            async with asyncio.timeout(3):
                data = await self.send(RequestMethod.GET, "stats")
            latency = asyncio.get_running_loop().time() - started
            self.load_latency = .7 * self.load_latency + .3 * latency if self.load_latency else latency
            self.publish_stats(data)
        except (aiohttp.ClientError, TimeoutError, NodeException, NodeNotAvailable, KeyError, TypeError):
            return

    async def poll_stats(self):
        while True:
            await asyncio.sleep(15)
            await self.refresh_stats()

    @property
    def players(self) -> Dict[int, Player]:
        """Property which returns a dict containing the guild ID and the player object."""
        return self._players

    @property
    def bot(self) -> Bot:
        """Property which returns the discord.py client linked to this node"""
        return self._bot

    @property
    def player_count(self) -> int:
        """Property which returns how many players are connected to this node"""
        return len(self.players)

    @property
    def pool(self) -> NodePool:
        """Property which returns the pool this node is apart of"""
        return self._pool

    @property
    def latency(self) -> float:
        """Property which returns the latency of the node"""
        return Ping(self._host, port=self._port).get_ping()

    async def _update_handler(self, data: dict) -> None:
        await self._bot.wait_until_ready()

        if not data:
            return

        if data["t"] == "VOICE_SERVER_UPDATE":
            guild_id = int(data["d"]["guild_id"])
            try:
                player = self._players[guild_id]
                await player.on_voice_server_update(data["d"])
            except KeyError:
                return

        elif data["t"] == "VOICE_STATE_UPDATE":
            if int(data["d"]["user_id"]) != self._bot.user.id:
                return

            guild_id = int(data["d"]["guild_id"])
            try:
                player = self._players[guild_id]
                await player.on_voice_state_update(data["d"])
            except KeyError:
                return

    async def _listen(self) -> None:
        backoff = ExponentialBackoff(base=7)

        while True:
            try:
                msg = await self._websocket.receive()

                if msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.CLOSED):
                    self._available = False
                    self._logger.warning(f"WebSocket closed for node [{self._identifier}]")
                    break

                elif msg.type == aiohttp.WSMsgType.ERROR:
                    self._available = False
                    self._logger.error(f"WebSocket error for node [{self._identifier}]")
                    break

                if msg.type == aiohttp.WSMsgType.TEXT:
                    self._bot.loop.create_task(self._handle_payload(msg.json()))

            except aiohttp.ClientConnectionError as e:
                self._logger.error(f"Connection error: {e}")
                self._available = False
                break

            except Exception as e:
                self._logger.exception(f"Unexpected error: {e}")
                self._available = False
                break

        if self.players and self._pool._balancer and (not self._failover_task or self._failover_task.done()):
            self._failover_task = self._bot.loop.create_task(self._pool.fail_over(self))
        while not self._available:
            retry = backoff.delay()
            self._logger.info(f"Trying to reconnect node [{self._identifier}] in {round(retry)}s")
            await asyncio.sleep(retry)
            try:
                await self.connect()
            except Exception as e:
                self._logger.error(f"Reconnection failed: {e}")

    async def _handle_payload(self, data: dict) -> None:
        op = data.get("op", None)
        if not op:
            return

        if op == "stats":
            self.publish_stats(data)
            return

        if "guildId" in data:
            if not (player := self._players.get(int(data["guildId"]))) or player.node is not self:
                return

        if op == "event":
            await player._dispatch_event(data)
        elif op == "playerUpdate":
            await player._update_state(data)

    async def send(self, method: RequestMethod, query: str, data: Union[dict, str] = {}) -> dict:
        operation = query.split("?", 1)[0].split("/", 1)[0]
        if operation not in {"sessions", "loadtracks", "info", "stats", "decodetrack", "decodetracks"}:
            operation = "other"
        with metrics.node_latency.labels(operation).time():
            try:
                result = await self._send(method, query, data)
            except Exception as error:
                metrics.node_operations.labels(operation, "error").inc()
                if operation != "loadtracks":
                    action = next((key for key in ("voice", "track", "paused", "position", "volume", "filters")
                                   if isinstance(data, dict) and key in data), None)
                    record(_logger, "lavalink_request_failed", node=self._identifier, method=method.name,
                           operation=operation, action=action, status=getattr(error, "status", None),
                           traceback=python_trace(error))
                raise
        outcome = "source_error" if operation == "loadtracks" and isinstance(result, dict) and result.get("loadType") == "error" else "ok"
        metrics.node_operations.labels(operation, outcome).inc()
        return result

    async def _send(self, method: RequestMethod, query: str, data: Union[dict, str]) -> dict:
        if not self._available:
            raise NodeNotAvailable(f"The node '{self._identifier}' is unavailable.")

        uri: str = f"{self._rest_uri}/{NODE_VERSION}/{query}"
        async with self._session.request(
            method=method.value,
            url=uri,
            headers={"Authorization": self._password},
            json=data
        ) as resp:
            if method == RequestMethod.DELETE and resp.status in (204, 404):
                return None
            if resp.status >= 300:
                raise NodeHTTPError(resp.status)

            if method == RequestMethod.DELETE:
                return await resp.json(content_type=None)

            return await resp.json()

    async def connect(self) -> Node:
        """Initiates a connection with a Lavalink node and adds it to the node pool."""

        try:
            if self._available:
                self._logger.info(f"Node [{self._identifier}] already connected.")
                return

            store = getattr(self._bot, "snapshots", None)
            headers = self._headers.copy()
            async with asyncio.timeout(15):
                if store and not self._session_id:
                    self._session_id = await store.node_session(self._identifier)
                if self._session_id:
                    headers["Session-Id"] = self._session_id
                self._websocket = await self._session.ws_connect(
                    self._websocket_uri, headers=headers, heartbeat=self._heartbeat
                )
                ready = await self._websocket.receive_json()
                if ready.get("op") != "ready" or not ready.get("sessionId"):
                    self._logger.warning("lavalink_ready_missing node=%s", self._identifier)
                    raise NodeConnectionFailure(f"The connection to node '{self._identifier}' failed.")
                self._session_id = ready["sessionId"]
                self.resumed = bool(ready.get("resumed"))
                self._available = True
                self._info = NodeInfo(await self.send(RequestMethod.GET, query="info"))
                if store:
                    await self.send(RequestMethod.PATCH, query=f"sessions/{self._session_id}",
                                    data={"resuming": True, "timeout": 120})
                    await store.remember_node_session(self._identifier, self._session_id)
            self._task = self._bot.loop.create_task(self._listen())
            if self._pool._balancer:
                await self.clear_retired_players()
                await self.refresh_stats()
                if not self._stats_task or self._stats_task.done():
                    self._stats_task = self._bot.loop.create_task(self.poll_stats())

            self._logger.info(f"Node [{self._identifier}] is connected!")

        except aiohttp.ClientConnectorError:
            raise NodeConnectionFailure(
                f"The connection to node '{self._identifier}' failed."
            )
        except aiohttp.WSServerHandshakeError:
            raise NodeConnectionFailure(
                f"The password for node '{self._identifier}' is invalid."
            )
        except aiohttp.InvalidURL:
            raise NodeConnectionFailure(
                f"The URI for node '{self._identifier}' is invalid."
            )
        except (Exception, asyncio.CancelledError):
            self._available = False
            if self._websocket and not self._websocket.closed:
                await self._websocket.close()
            raise

        if self.players and not self.resumed:
            await self.reconnect()

        return self

    async def clear_retired_players(self):
        for guild_id, session_id in tuple(self.retired_players.items()):
            if session_id != self._session_id or guild_id in self.players:
                self.retired_players.pop(guild_id, None)
                continue
            try:
                async with asyncio.timeout(3):
                    await self.send(RequestMethod.DELETE, f"sessions/{session_id}/players/{guild_id}")
            except (aiohttp.ClientError, NodeException, TimeoutError):
                continue
            self.retired_players.pop(guild_id, None)

    async def disconnect(self, remove_from_pool: bool = False) -> None:
        """Disconnects a connected Lavalink node and removes it from the node pool.
           This also destroys any players connected to the node.
        """
        for player in self.players.copy().values():
            await player.teardown()

        await self._websocket.close()
        if remove_from_pool:
            del self._pool._nodes[self._identifier]
        self._available = False
        self._task.cancel()
        if self._stats_task:
            self._stats_task.cancel()
        if self._failover_task:
            self._failover_task.cancel()

        self._logger.info(f"Node [{self._identifier}] is disconnected!")

    async def reconnect(self) -> None:
        if self._pool._balancer:
            await self._pool.fail_over(self, reconnect=True)
            return
        await asyncio.sleep(10)
        for player in self.players.copy().values():
            await asyncio.sleep(3)
            try:
                if player._voice_state:
                    await player._dispatch_voice_update(player._voice_state)

                if player.current:
                    await player.play(track=player.current, start=min(player._last_position, player.current.length))

                    if player.is_paused:
                        await player.set_pause(True)
            except:
                await player.teardown()
            await asyncio.sleep(2)

    async def build_track(
        self,
        identifier: str,
        requester: Member = None
    ) -> Track:
        """
        Builds a track using a valid track identifier

        You can also pass in a discord.py Context object to get a
        Context object on the track it builds.
        """

        data = await self.send(RequestMethod.GET, f"decodetrack?encodedTrack={identifier}")
        if "info" in data:
            return Track.from_lavalink(data, requester)
        return Track(track_id=identifier, info=data, requester=requester)

    async def get_tracks(
        self,
        query: str,
        *,
        requester: Member,
        search_type: SearchType = None
    ) -> Union[List[Track], Playlist]:
        """
        Fetches tracks from the node's REST api to parse into Lavalink.

        You can also pass in a discord.py Context object to get a
        Context object on any track you search.
        """
        identifier, source = track_identifier(query)
        if not identifier:
            return None

        route = f"loadtracks?identifier={quote(identifier)}"
        try:
            for attempt in range(2):
                if attempt:
                    await asyncio.sleep(0.25)
                try:
                    async with asyncio.timeout(8):
                        response = await self.send(RequestMethod.GET, route)
                except (aiohttp.ClientConnectionError, TimeoutError):
                    if attempt:
                        raise
                    continue
                load_type = response.get("loadType") if isinstance(response, dict) else None
                data = response.get("data") if isinstance(response, dict) else None
                if load_type != "error":
                    break
                if not isinstance(data, dict):
                    raise ValueError("Invalid Lavalink error payload")
                failure = source_failure(data)
                if attempt or failure["category"] != "source_timeout":
                    event_id = record(_logger, "lavalink_lookup_failed", node=self._identifier, source=source, **failure)
                    raise TrackLoadError(failure=failure["category"], retryable=failure["severity"] == "fault",
                                         event_id=event_id)

            if load_type == "empty":
                return None
            if load_type in ("playlist", "recommendations"):
                return Playlist(playlist_info=data["info"], tracks=data["tracks"], requester=requester)
            if load_type == "search" and isinstance(data, list):
                return [Track.from_lavalink(track, requester) for track in data]
            if load_type == "track":
                return [Track.from_lavalink(data, requester)]
            raise ValueError("Invalid Lavalink load type or payload")
        except (aiohttp.ClientError, NodeNotAvailable, NodeHTTPError, TimeoutError,
                AttributeError, KeyError, TypeError, ValueError) as error:
            status = getattr(error, "status", None)
            if isinstance(error, TimeoutError):
                category = "node_timeout"
            elif isinstance(error, NodeHTTPError):
                category = "node_http"
            elif isinstance(error, (aiohttp.ClientConnectionError, NodeNotAvailable)):
                category = "node_connection"
            else:
                category = "invalid_response"
            event_id = record(_logger, "lavalink_lookup_failed", node=self._identifier, source=source, category=category,
                              status=status, traceback=python_trace(error))
            raise TrackLoadError(failure=category, retryable=True, event_id=event_id) from error

    async def update_refresh_yt_access_token(self, token: YTToken) -> dict:
        if not self._available:
            raise NodeNotAvailable(f"The node '{self._identifier}' is unavailable.")

        uri: str = f"{self._rest_uri}/youtube"
        async with self._session.request(
            method="POST",
            url=uri,
            headers={"Authorization": self._password},
            json={"refreshToken": token.token}
        ) as resp:
            if resp.status >= 300:
                raise NodeException(f"Getting errors from Lavalink REST api")

class NodePool:
    """The base class for the node pool.
       This holds all the nodes that are to be used by the bot.
    """

    _nodes: Dict[str, Node] = {}
    _balancer: Optional[NodeBalancer] = None
    _migration_slots = None

    def __repr__(self):
        return f"<Voicelink.NodePool node_count={self.node_count}>"

    @property
    def nodes(self) -> Dict[str, Node]:
        """Property which returns a dict with the node identifier and the Node object."""
        return self._nodes

    @property
    def node_count(self) -> Optional[Node]:
        return len(self._nodes.values())

    @classmethod
    def get_best_node(cls, *, algorithm: NodeAlgorithm) -> Node:
        """Fetches the best node based on an NodeAlgorithm.
         This option is preferred if you want to choose the best node
         from a multi-node setup using either the node's latency
         or the node's voice region.
         Use NodeAlgorithm.BY_PING if you want to get the best node
         based on the node's latency.
         Use NodeAlgorithm.by_region if you want to get the best node
         based on the node's voice region. This method will only work
         if you set a voice region when you create a node.
         Use NodeAlgorithm.BY_PLAYERS if you want to get the best node
         based on how players it has. This method will return a node with
         the least amount of players
        """
        available_nodes = [node for node in cls._nodes.values() if node._available]

        if not available_nodes:
            raise NoNodesAvailable("There are no nodes available.")

        if algorithm == NodeAlgorithm.BY_PING:
            tested_nodes = {node: node.latency for node in available_nodes}
            return min(tested_nodes, key=tested_nodes.get)

        elif algorithm == NodeAlgorithm.BY_PLAYERS:
            tested_nodes = {node: len(node.players.keys()) for node in available_nodes}
            return min(tested_nodes, key=tested_nodes.get)

    @classmethod
    def get_node(cls, *, identifier: str = None, source: str = None, exclude: Node = None) -> Node:
        """Fetches a node from the node pool using it's identifier.
           If no identifier is provided, it will choose a node at random.
        """

        nodes = [node for node in cls._nodes.values() if not identifier or node._identifier == identifier]
        if cls._balancer:
            return cls._balancer.choose(nodes, source=source, exclude=exclude)

        available_nodes = [node for node in nodes if node.is_connected]
        if source or exclude is not None:
            available_nodes = [node for node in available_nodes if node is not exclude and node._available
                               and (not source or node.supports(source))]

        if not available_nodes:
            raise NoNodesAvailable("There are no nodes available.")

        return min(available_nodes, key=lambda node: (len(node.players), node._identifier))

    @classmethod
    async def load_tracks(cls, query, *, requester, node=None, search_type=None):
        with lookup_report():
            if node is None:
                try:
                    node = cls.get_node()
                except NoNodesAvailable as error:
                    _, source = track_identifier(query)
                    event_id = record(_logger, "lavalink_lookup_failed", source=source, category="no_nodes")
                    raise TrackLoadError(failure="no_nodes", event_id=event_id) from error
            try:
                return await node.get_tracks(query, requester=requester, search_type=search_type)
            except TrackLoadError as error:
                if not error.retryable:
                    raise
                _, source = track_identifier(query)
                try:
                    alternative = cls.get_node(source=source, exclude=node)
                except NoNodesAvailable:
                    alternative = None
                if alternative is None:
                    record(_logger, "lavalink_lookup_failover", node=node._identifier, source=source,
                           outcome="unavailable")
                    raise

            try:
                result = await alternative.get_tracks(query, requester=requester, search_type=search_type)
            except TrackLoadError:
                record(_logger, "lavalink_lookup_failover", node=node._identifier, alternative=alternative._identifier,
                       source=source, outcome="failed")
                raise
            record(_logger, "lavalink_lookup_failover", level="info", node=node._identifier,
                   alternative=alternative._identifier, source=source,
                   outcome="recovered" if result else "empty")
            return result

    @classmethod
    async def reserve_node(cls, *, identifier=None, source=None, exclude=None):
        nodes = [node for node in cls._nodes.values() if not identifier or node._identifier == identifier]
        if cls._balancer:
            return await cls._balancer.reserve(nodes, source=source, exclude=exclude)
        return cls.get_node(identifier=identifier, source=source, exclude=exclude)

    @classmethod
    async def fail_over(cls, node, *, reconnect=False):
        if cls._migration_slots is None:
            cls._migration_slots = asyncio.Semaphore(4)
        players = tuple(node.players.values())
        for offset in range(0, len(players), 8):
            await asyncio.gather(*(cls.recover_player(player, node, reconnect) for player in players[offset:offset + 8]))

    @classmethod
    async def recover_player(cls, player, node, reconnect):
        for delay in (0, 3, 9, 24):
            await asyncio.sleep(delay)
            if player.node is not node or not player.accepts_tracks or (node._available and not reconnect):
                return
            try:
                async with cls._migration_slots:
                    await player.change_node(exclude=None if reconnect else node, target=node if reconnect else None)
                metrics.node_operations.labels("failover", "ok").inc()
                return
            except (NoNodesAvailable, NodeNotAvailable, NodeException, aiohttp.ClientError, TimeoutError) as error:
                reason = "voice" if isinstance(error, TimeoutError) and player._voice_ready.is_set() else "node"
                metrics.node_operations.labels("failover", reason).inc()
                node._logger.warning("node_failover_failed node=%s reason=%s error=%s",
                                     node._identifier, reason, type(error).__name__)

    @classmethod
    async def create_node(
        cls,
        *,
        bot: Client,
        host: str,
        port: str,
        password: str,
        identifier: str,
        secure: bool = False,
        heartbeat: int = 30,
        yt_ratelimit: dict = None,
        session: Optional[aiohttp.ClientSession] = None,
        resume_key: Optional[str] = None,
        logger: Optional[logging.Logger] = None
    ) -> Node:
        """Creates a Node object to be then added into the node pool.
        """
        if identifier in cls._nodes.keys():
            raise NodeCreationError(f"A node with identifier '{identifier}' already exists.")

        if not logger:
            logger = logging.getLogger("vocard")

        node = Node(
            pool=cls, bot=bot, host=host, port=port, password=password,
            identifier=identifier, secure=secure, heartbeat=heartbeat, yt_ratelimit=yt_ratelimit,
            session=session, resume_key=resume_key, logger=logger
        )

        try:
            await node.connect()
        except (Exception, asyncio.CancelledError):
            bot.remove_listener(node._update_handler, "on_socket_response")
            if session is None:
                await node._session.close()
            raise
        cls._nodes[node._identifier] = node
        return node
