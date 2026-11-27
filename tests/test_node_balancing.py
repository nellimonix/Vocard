import asyncio
import time
import unittest
from collections import Counter
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from voicelink.balancing import NodeBalancer
from voicelink.exceptions import NoNodesAvailable
from voicelink.player import Player


def node(identifier, *, playing=0, cpu=0.1, sources=("youtube", "yandexmusic")):
    return SimpleNamespace(
        _identifier=identifier, is_connected=True, _available=True, _session_id="session",
        stats_received_at=time.monotonic(),
        stats=SimpleNamespace(players_active=playing, players_total=playing, cpu_system_load=cpu, used=300,
                              reservable=1000, allocated=800),
        load_cpu=cpu, load_latency=.05, load_deficit=.01,
        supports=lambda source: source in sources, players={}, _players={}, retired_players={},
    )


class NodeBalancingTests(unittest.IsolatedAsyncioTestCase):
    async def test_burst_of_500_new_players_uses_both_nodes(self):
        balancer = NodeBalancer()
        nodes = [node("first"), node("second")]
        selected = await asyncio.gather(*(balancer.reserve(nodes) for _ in range(500)))
        self.assertEqual(Counter(choice._identifier for choice in selected), {"first": 250, "second": 250})

    async def test_fresh_global_stats_and_source_override_local_counts(self):
        balancer = NodeBalancer()
        heavy = node("heavy", playing=100, cpu=.5, sources=("youtube",))
        light = node("light", playing=20, cpu=.1)
        light.players = dict.fromkeys(range(200))
        self.assertIs(balancer.choose([heavy, light]), light)
        self.assertIs(balancer.choose([heavy, light], source="yandexmusic"), light)
        light.stats_received_at -= balancer.max_age + 1
        self.assertIs(balancer.choose([heavy, light]), heavy)
        with self.assertRaises(NoNodesAvailable):
            balancer.choose([heavy, light], source="yandexmusic")

    async def test_node_outage_preserves_current_track_position_and_pause(self):
        original, replacement = node("failed"), node("target")
        original._available = False
        track = SimpleNamespace(source="youtube", is_stream=False, is_seekable=True, length=10000, end_time=None)
        player = SimpleNamespace(
            node=original, _node=original, _closing=False, accepts_tracks=True, current=track, _paused=True,
            position=4400, _last_position=4300, volume=87, filters=SimpleNamespace(get_all_payloads=dict),
            _migration_lock=asyncio.Lock(), _advance_lock=asyncio.Lock(),
            _voice_ready=asyncio.Event(), _audio_ready=asyncio.Event(),
            _voice_state={}, guild=SimpleNamespace(id=17), invalidate_progress=Mock(),
            send=AsyncMock(), play=AsyncMock(), save_snapshot=Mock(), invoke_controller=AsyncMock(),
        )
        original._players[17] = player

        async def voice(data):
            player._voice_ready.set()
            player._audio_ready.set()

        player._dispatch_voice_update = voice
        with patch("voicelink.player.NodePool.reserve_node", new=AsyncMock(return_value=replacement)):
            await Player.change_node(player, exclude=original)
        self.assertNotIn(17, original._players)
        self.assertIs(replacement._players[17], player)
        self.assertEqual(original.retired_players, {17: "session"})
        player.play.assert_awaited_once_with(track, start=4400, paused=True)
        player.invoke_controller.assert_awaited_once_with(keep_message=True)
