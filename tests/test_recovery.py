import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call, patch

from voicelink.enums import RequestMethod
from voicelink.recovery import PlayerRecovery
from voicelink.snapshots import SnapshotStore


class RestorePlayerTests(unittest.IsolatedAsyncioTestCase):
    def player(self, *, resumed):
        controller = object()
        channel = SimpleNamespace(id=12, get_partial_message=Mock(return_value=controller))
        track = SimpleNamespace(track_id="encoded", is_seekable=True, is_stream=False, length=30000, end_time=None)
        player = SimpleNamespace(
            guild=SimpleNamespace(get_channel_or_thread=Mock(return_value=channel)),
            settings={}, autoplay=False, volume=100, node=SimpleNamespace(resumed=resumed, _identifier="A"),
            _voice_ready=asyncio.Event(), _audio_ready=asyncio.Event(), _track_ready=asyncio.Event(),
            _controller_view=None, queue=SimpleNamespace(is_empty=True), current=track,
            _last_position=0,
            filters=SimpleNamespace(get_all_payloads=lambda: {"timescale": {"speed": 1.1}}),
            send=AsyncMock(), play=AsyncMock(), invoke_controller=AsyncMock(),
            update_voice_status=AsyncMock(), _schedule_inactive_cleanup_timer=Mock(),
        )
        player._voice_ready.set()
        player._track_ready.set()
        return player, track, channel, controller

    async def test_resumes_matching_lavalink_attempt_without_replaying_track(self):
        player, track, channel, controller = self.player(resumed=True)
        player._audio_ready.set()
        player.send.side_effect = [
            {"track": {"encoded": "encoded", "userData": {"yamusic_attempt": "playing"}},
             "state": {"position": 9000}},
            {},
        ]
        data = {"node": "A", "play_attempt": "playing", "controller_id": 10,
                "controller_channel_id": 12, "is_paused": True, "paused_since": 2000.0}
        with patch("voicelink.recovery.restore_queue", return_value=track):
            await PlayerRecovery.restore_player(None, player, data, 1)
        player.play.assert_not_awaited()
        player.send.assert_any_await(RequestMethod.GET)
        self.assertEqual(player._last_position, 9000)
        self.assertEqual(player.paused_since, 2000.0)
        self.assertTrue(player._paused)
        self.assertIs(player.controller, controller)
        channel.get_partial_message.assert_called_once_with(10)

    async def test_cold_recovery_waits_for_confirmed_audio_and_clamps_position(self):
        player, track, _, _ = self.player(resumed=False)
        data = {"position": 40000, "volume": 70, "is_paused": True}
        player.send.side_effect = [{}, {"state": {"position": 29700}}, {"state": {"position": 29740}}, {}]
        with patch("voicelink.recovery.restore_queue", return_value=track):
            recovering = asyncio.create_task(PlayerRecovery.restore_player(None, player, data, 1))
            await asyncio.sleep(0)
            player.play.assert_not_awaited()
            player._audio_ready.set()
            with patch("voicelink.recovery.time.time", return_value=8000):
                await recovering
        self.assertEqual(player.paused_since, 8000)
        player.play.assert_awaited_once_with(track, start=29700, paused=False)
        self.assertEqual(player.send.await_args_list, [
            call(RequestMethod.PATCH, data={"volume": 0, "paused": False, "filters": {"timescale": {"speed": 1.1}}}),
            call(RequestMethod.GET),
            call(RequestMethod.GET),
            call(RequestMethod.PATCH, data={"paused": True, "volume": 70}),
        ])
        self.assertTrue(player._paused)
        self.assertEqual(player._last_position, 29740)
        player.invoke_controller.assert_awaited_once()

    async def test_ready_retry_preserves_player_that_already_handles_commands(self):
        guild = SimpleNamespace(voice_client=object())
        bot = SimpleNamespace(get_guild=Mock(return_value=guild))
        collection = SimpleNamespace(find_one_and_update=AsyncMock())
        store = SnapshotStore(collection, bot)
        store.ready_shards.add(0)
        recovery = PlayerRecovery(bot, store)
        results = await asyncio.gather(recovery.restore_guild(19, 0), recovery.restore_guild(19, 0))
        self.assertEqual(results, [True, True])
        collection.find_one_and_update.assert_not_awaited()
