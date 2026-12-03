import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import _bootstrap
from voicelink.enums import LoopType
from voicelink.objects import Track
from voicelink.queue import Queue
from voicelink.snapshots import SnapshotStore, player_snapshot, resume_position, restore_queue


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        self.user = SimpleNamespace(id=1, name="test", display_avatar=None)
        self.player = SimpleNamespace(
            guild=SimpleNamespace(id=42, get_member=lambda _: None),
            bot=SimpleNamespace(user=self.user),
            queue=Queue(20, True, str),
            channel=SimpleNamespace(id=10),
            context=SimpleNamespace(channel=SimpleNamespace(id=11)),
            controller=None, current=None, _last_position=0, position=0,
            node=SimpleNamespace(_identifier="PRIMARY"),
            settings={}, dj=self.user, _paused=False, paused_since=None, _play_attempt=None, autoplay=False,
            volume=100, playback_stopped=False, inactive_cleanup_at=None,
            filters=SimpleNamespace(get_filters=list),
        )

    def make_track(self, artist_url=None):
        return Track(
            track_id="same",
            info={"identifier": "id", "length": 6000, "uri": "https://example.org/id", "sourceName": "youtube"},
            requester=self.user, artist_url=artist_url,
        )

    def test_duplicate_entries_keep_exact_current_and_metadata(self):
        first = self.make_track()
        second = self.make_track("https://example.org/artist")
        self.player.queue._queue = [first, second]
        self.player.queue._position = 2
        self.player.queue._repeat_position = 1
        self.player.queue._repeat.set_mode(LoopType.QUEUE)
        self.player.current = second
        self.player._paused = True
        self.player.paused_since = 1000.5
        data = player_snapshot(self.player)
        self.assertEqual(data["paused_since"], 1000.5)
        restored = restore_queue(self.player, data)
        self.assertIs(restored, self.player.queue._queue[1])
        self.assertIsNot(restored, self.player.queue._queue[0])
        self.assertEqual(restored.artist_url, second.artist_url)
        self.assertEqual(restored.requester.id, 1)
        self.assertEqual(self.player.queue._position, 2)
        self.assertEqual(self.player.queue._repeat_position, 1)
        self.assertEqual(self.player.queue._repeat.mode, LoopType.QUEUE)

    def test_legacy_queue_skips_bad_entry_without_advancing_position(self):
        info = self.make_track().info
        data = {"queue": {"tracks": [{}, {"track_id": "same", "requester_id": 23}], "position": 2}}
        with patch.object(Track, "decode", return_value=info):
            restored = restore_queue(self.player, data, version=0)
        self.assertEqual(self.player.queue._position, 1)
        self.assertIs(restored, self.player.queue._queue[0])
        self.assertEqual(restored.requester.id, 23)

    def test_idle_snapshot_does_not_replay_history(self):
        self.player.queue._queue = [self.make_track()]
        self.player.queue._position = 1
        self.player.playback_stopped = True
        self.assertIsNone(restore_queue(self.player, player_snapshot(self.player)))
        self.assertTrue(self.player.queue.is_empty)

    def test_resume_position_respects_streams_and_track_end(self):
        track = self.make_track()
        track.end_time = 4000
        self.assertEqual(resume_position(track, 9000), 3999)
        track.is_stream = True
        self.assertEqual(resume_position(track, 9000), 0)

    def test_remove_does_not_delete_the_same_track_from_history(self):
        first, second = self.make_track(), self.make_track()
        self.player.queue._queue = [first, second]
        self.player.queue._position = 1
        removed = self.player.queue.remove(1)
        self.assertIs(removed[1], second)
        self.assertIs(self.player.queue._queue[0], first)


class SnapshotWriteTests(unittest.IsolatedAsyncioTestCase):
    async def test_late_write_cannot_replace_tombstone(self):
        entered = asyncio.Event()
        finish = asyncio.Event()
        row = {"revision": 4, "generation": 2}

        async def update(selector, update):
            values = update[0]["$set"]
            if values["active"]:
                entered.set()
                await finish.wait()
            matches = row["revision"] < selector["revision"]["$lt"] and row["generation"] == selector["generation"]
            if matches:
                row.update(values)
            return SimpleNamespace(matched_count=int(matches))

        store = SnapshotStore(SimpleNamespace(update_one=AsyncMock(side_effect=update)), SimpleNamespace(shard_count=4))
        player = SimpleNamespace(guild=SimpleNamespace(id=42))
        store.attach(player, {"_id": 42, "revision": 4, "generation": 2,
                              "lease_until": datetime.now(timezone.utc) + timedelta(seconds=30)})
        with patch("voicelink.snapshots.player_snapshot", Mock(return_value={})):
            pending = asyncio.create_task(store.write(player, active=True))
            await entered.wait()
            self.assertTrue(await store.write(player, active=False))
            finish.set()
            self.assertFalse(await pending)
        self.assertFalse(row["active"])
        self.assertEqual(row["revision"], 6)
