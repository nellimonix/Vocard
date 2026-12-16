import hashlib
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import _bootstrap
import discord
from bson.int64 import Int64
from discord.ext import commands

from voicelink import announcements as ann
from voicelink import MongoDBHandler


class AnnouncementTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.guild = SimpleNamespace(id=42, me=object(), get_channel=Mock())
        self.channel = Mock(spec=discord.TextChannel, guild=self.guild, id=71,
                            type=discord.ChannelType.text, mention="<#71>")
        self.perms = discord.Permissions(view_channel=True, send_messages=True, embed_links=True)
        self.channel.permissions_for.return_value = self.perms
        self.guild.get_channel.side_effect = lambda cid: self.channel if cid == self.channel.id else None
        self.get = self.enterContext(patch.object(MongoDBHandler, "get_settings", new=AsyncMock(return_value={})))
        self.update = self.enterContext(patch.object(MongoDBHandler, "update_settings", new=AsyncMock(return_value=True)))

    def interaction(self, action=ann.OPEN, *, manager=True):
        return SimpleNamespace(
            application_id=100, type=discord.InteractionType.component, guild=self.guild,
            permissions=discord.Permissions(manage_guild=manager), user=object(),
            message=SimpleNamespace(author=SimpleNamespace(id=100),
                                    flags=SimpleNamespace(ephemeral=action != ann.OPEN)),
            data={"custom_id": action, "values": ["71"]},
            response=SimpleNamespace(defer=AsyncMock()), edit_original_response=AsyncMock(),
        )

    async def test_unrelated_or_public_controls_are_ignored(self):
        foreign = self.interaction()
        foreign.message.author.id = 99
        forged = self.interaction(ann.SELECT)
        forged.message.flags.ephemeral = False
        for event in (foreign, forged, self.interaction("player:pause"), self.interaction("yamusic:announcements:disable")):
            await ann.handle_announcement_settings(event)
            event.response.defer.assert_not_awaited()
        self.update.assert_not_awaited()

    async def test_permission_required_for_every_action(self):
        for action in (ann.OPEN, ann.SELECT):
            event = self.interaction(action, manager=False)
            await ann.handle_announcement_settings(event)
            self.assertEqual(event.edit_original_response.await_args.kwargs["content"], ann.text("denied"))
        self.update.assert_not_awaited()

    async def test_open_private_menu_and_choose(self):
        self.get.return_value = {"lang": "EN"}
        event = self.interaction()
        await ann.handle_announcement_settings(event)
        event.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
        view = event.edit_original_response.await_args.kwargs["view"]
        self.assertEqual([item.custom_id for item in view.children], [ann.SELECT])
        self.assertEqual((view.children[0].min_values, view.children[0].max_values), (1, 1))
        self.assertEqual(event.edit_original_response.await_args.kwargs["content"], "Канал для рассылок")
        self.assertEqual(view.children[0].channel_types, [discord.ChannelType.text])
        self.assertEqual(ann.settings_button().custom_id, ann.OPEN)
        self.assertEqual(ann.settings_button().label, "Настроить рассылку")
        self.assertIn("{0}", ann.text("saved"))
        view.stop()
        select = self.interaction(ann.SELECT)
        await ann.handle_announcement_settings(select)
        self.update.assert_awaited_once_with(42, {"$set": {ann.CHANNEL_SETTING: 71, ann.SOURCE_SETTING: "admin"}})
        self.assertIn("<#71>", select.edit_original_response.await_args.kwargs["content"])

    async def test_removed_foreign_announcement_or_inaccessible_channels(self):
        for cid in ("0", "77", "invalid"):
            event = self.interaction(ann.SELECT)
            event.data["values"] = [cid]
            await ann.handle_announcement_settings(event)
        self.channel.guild = SimpleNamespace(id=43)
        await ann.handle_announcement_settings(self.interaction(ann.SELECT))
        self.channel.guild = self.guild
        self.channel.type = discord.ChannelType.news
        await ann.handle_announcement_settings(self.interaction(ann.SELECT))
        self.channel.type = discord.ChannelType.text
        for key in ("view_channel", "send_messages", "embed_links"):
            setattr(self.perms, key, False)
            event = self.interaction(ann.SELECT)
            await ann.handle_announcement_settings(event)
            self.assertIsNotNone(event.edit_original_response.await_args.kwargs["view"])
            setattr(self.perms, key, True)
        self.update.assert_not_awaited()

    async def test_does_not_clear_channel_with_empty_or_malformed_selection(self):
        for values in ([], None, ["71", "72"], [None], ["0"], ["9" * 20]):
            event = self.interaction(ann.SELECT)
            event.data["values"] = values
            await ann.handle_announcement_settings(event)
            self.assertEqual(event.edit_original_response.await_args.kwargs["content"], ann.text("unavailable"))
        self.update.assert_not_awaited()

    async def test_menu_preselects_the_stored_channel_only_if_visible(self):
        self.get.return_value = {ann.CHANNEL_SETTING: Int64(71)}
        event = self.interaction()
        await ann.handle_announcement_settings(event)
        view = event.edit_original_response.await_args.kwargs["view"]
        self.assertEqual(view.to_components()[0]["components"][0]["default_values"], [{"id": 71, "type": "channel"}])
        self.channel.permissions_for.side_effect = lambda who: self.perms if who is self.guild.me else discord.Permissions.none()
        await ann.handle_announcement_settings(event)
        view = event.edit_original_response.await_args.kwargs["view"]
        self.assertFalse(view.children[0].default_values)
        await ann.handle_announcement_settings(self.interaction(ann.SELECT))
        self.update.assert_not_awaited()

    async def test_missing_or_deleted_channel_never_falls_back(self):
        for value in (None, 99, 0, True, "71", 2**63):
            self.get.return_value = {ann.CHANNEL_SETTING: value}
            self.assertIsNone(await ann.announcement_channel(self.guild))
        self.get.return_value = {}
        self.assertIsNone(await ann.announcement_channel(self.guild))
        self.get.return_value = {ann.CHANNEL_SETTING: 71}
        self.assertIs(await ann.announcement_channel(self.guild), self.channel)
        self.perms.embed_links = False
        self.assertIsNone(await ann.announcement_channel(self.guild))
        self.get.assert_awaited_with(42, force_refresh=True)

    async def test_failed_write_does_not_confirm(self):
        self.update.return_value = False
        event = self.interaction(ann.SELECT)
        await ann.handle_announcement_settings(event)
        self.assertEqual(event.edit_original_response.await_args.kwargs["content"], ann.text("failed"))

    async def test_draft_respects_admin_choice_and_reuses_settings_row(self):
        template = {"components": [{"type": 1, "components": [{"type": 2, "style": 5}]}]}
        self.assertIsNone(await ann.prepare_announcement(self.guild, template))
        self.get.return_value = {ann.CHANNEL_SETTING: 71}
        channel, payload = await ann.prepare_announcement(self.guild, template)
        self.assertIs(channel, self.channel)
        self.assertEqual(len(template["components"]), 1)
        self.assertEqual(payload["components"][0], template["components"][0])
        self.assertEqual(payload["components"][1]["components"][0]["custom_id"], ann.OPEN)
        self.assertEqual(payload["allowed_mentions"], {"parse": []})
        self.assertEqual(payload["flags"], 4096)
        _, repeat = await ann.prepare_announcement(self.guild, payload)
        self.assertEqual(repeat, payload)
        self.get.return_value = {ann.CHANNEL_SETTING: None}
        self.assertIsNone(await ann.prepare_announcement(self.guild, template))

    async def test_hot_reload_keeps_a_single_listener_and_old_buttons(self):
        bot = commands.Bot(command_prefix="!", intents=discord.Intents.none())
        async with bot:
            await bot.load_extension("cogs.settings")
            old = bot.get_cog("settings")
            event = self.interaction()
            self.enterContext(patch.dict(ann.LangHandler._langs, {"RU": {}}))
            await bot.reload_extension("cogs.settings")
            self.assertEqual(ann.settings_button().label, "Настроить рассылку")
            self.assertIsNot(old, bot.get_cog("settings"))
            listeners = bot.extra_events["on_interaction"]
            self.assertEqual(len(listeners), 1)
            await listeners[0](event)
            event.edit_original_response.assert_awaited_once()
            self.assertIsNotNone(bot.get_command("settings view"))
            await bot.unload_extension("cogs.settings")
            self.assertFalse(bot.extra_events.get("on_interaction"))

    async def test_only_approved_channel_and_payload_are_sent_once(self):
        self.get.return_value = {ann.CHANNEL_SETTING: 71}
        self.guild._state = SimpleNamespace(http=SimpleNamespace(request=AsyncMock(return_value={"id": "9001"})))
        template = {"embeds": [{"title": "YaMusic"}]}
        _, payload = await ann.prepare_announcement(self.guild, template)
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        job = {"_id": "test:42", "channel_id": 71, "payload_sha256": digest, "status": "draft"}

        async def claim(query, update):
            if query != job:
                return None
            job.update(update["$set"])
            return job

        deliveries = SimpleNamespace(find_one_and_update=AsyncMock(side_effect=claim), update_one=AsyncMock())
        self.assertIsNone(await ann.deliver_approved(self.guild, "test", template, deliveries))
        job["status"] = "approved"
        self.assertIsNone(await ann.deliver_approved(self.guild, "test", {}, deliveries))
        job["channel_id"] = 99
        self.assertIsNone(await ann.deliver_approved(self.guild, "test", template, deliveries))
        self.guild._state.http.request.assert_not_awaited()
        job["channel_id"] = 71
        self.assertEqual(await ann.deliver_approved(self.guild, "test", template, deliveries), 9001)
        self.assertIsNone(await ann.deliver_approved(self.guild, "test", template, deliveries))
        self.guild._state.http.request.assert_awaited_once()
        sent = self.guild._state.http.request.await_args.kwargs["json"]
        self.assertTrue(sent["enforce_nonce"])
        self.assertEqual(sent["allowed_mentions"], {"parse": []})
        self.assertEqual(deliveries.update_one.await_args.args[1]["$set"], {"status": "sent", "message_id": 9001})

    async def test_unknown_delivery_result_needs_review(self):
        self.get.return_value = {ann.CHANNEL_SETTING: 71}
        self.guild._state = SimpleNamespace(http=SimpleNamespace(request=AsyncMock(side_effect=TimeoutError)))
        deliveries = SimpleNamespace(find_one_and_update=AsyncMock(return_value={}), update_one=AsyncMock())
        with self.assertRaises(TimeoutError):
            await ann.deliver_approved(self.guild, "test", {}, deliveries)
        self.assertEqual(deliveries.update_one.await_args.args[1]["$set"]["status"], "review")
