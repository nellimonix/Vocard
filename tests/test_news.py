import asyncio
import unittest
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import _bootstrap
import discord
from discord.ext import commands

from voicelink import MongoDBHandler, announcements as ann, news


class NewsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.settings = {}
        self.bot_perms = discord.Permissions(view_channel=True, send_messages=True, embed_links=True, manage_webhooks=True)
        self.admin_perms = discord.Permissions(view_channel=True, manage_webhooks=True, manage_guild=True)
        self.public = discord.Permissions(view_channel=True, send_messages=True)
        self.guild = SimpleNamespace(
            id=42, unavailable=False, rules_channel=None, public_updates_channel=None, safety_alerts_channel=None,
            default_role=object(), me=SimpleNamespace(joined_at=discord.utils.utcnow(), guild_permissions=self.bot_perms),
            webhooks=AsyncMock(return_value=[]),
        )
        self.chats = {cid: self.make_chat(cid) for cid in (71, 72)}
        self.guild.get_channel = self.chats.get
        self.guild.by_category = lambda: [(None, list(self.chats.values()))]
        self.hook = self.make_hook(333, 71)
        self.new_hook = self.make_hook(334, 72)
        self.restored = self.make_hook(335, 71)
        self.source = SimpleNamespace(
            guild=SimpleNamespace(id=news.SOURCE_GUILD), type=discord.ChannelType.news,
            follow=AsyncMock(return_value=self.hook),
        )
        self.client = SimpleNamespace(get_channel=Mock(return_value=self.source),
                                      fetch_webhook=AsyncMock(return_value=self.hook))
        self.enterContext(patch.object(MongoDBHandler, "get_settings", new=AsyncMock(return_value=self.settings)))
        self.write = self.enterContext(patch.object(MongoDBHandler, "update_settings", new=AsyncMock(side_effect=self.save)))
        self.db = self.enterContext(patch.object(MongoDBHandler, "_settings_db", new=AsyncMock()))

    def make_hook(self, hook_id, channel_id):
        return SimpleNamespace(
            id=hook_id, guild_id=42, channel_id=channel_id, type=discord.WebhookType.channel_follower,
            source_channel=SimpleNamespace(id=news.SOURCE_CHANNEL), source_guild=SimpleNamespace(id=news.SOURCE_GUILD),
            delete=AsyncMock(), edit=AsyncMock(),
        )

    def make_chat(self, cid):
        ch = Mock(spec=discord.TextChannel, id=cid, guild=self.guild, type=discord.ChannelType.text,
                  mention=f"<#{cid}>", send=AsyncMock(), webhooks=AsyncMock(return_value=[]))
        ch.name = "general"
        ch.is_nsfw.return_value = False
        ch.permissions_for.side_effect = lambda who: (
            self.bot_perms if who is self.guild.me else self.public if who is self.guild.default_role else self.admin_perms
        )
        return ch

    async def save(self, gid, update):
        self.assertEqual(gid, self.guild.id)
        self.settings.update(update.get("$set", {}))
        for key in update.get("$unset", {}):
            self.settings.pop(key, None)
        return True

    def event(self, action, *, private=False, value=None, channel_id=71):
        response = SimpleNamespace(defer=AsyncMock(), send_message=AsyncMock())
        response.is_done = lambda: bool(response.defer.await_count)
        return SimpleNamespace(
            client=self.client, type=discord.InteractionType.component, application_id=100, user=object(),
            guild=self.guild, channel_id=channel_id, permissions=self.admin_perms,
            data={"custom_id": action, "values": [] if value is None else [str(value)]},
            message=SimpleNamespace(author=SimpleNamespace(id=100), flags=SimpleNamespace(ephemeral=private),
                                    delete=AsyncMock()),
            response=response, edit_original_response=AsyncMock(), delete_original_response=AsyncMock(),
        )

    async def act(self, action, **kwargs):
        event = self.event(news.PREFIX + action, **kwargs)
        await news.handle_interaction(event)
        return event

    async def test_join_offers_once_and_close_does_not_subscribe(self):
        self.db.update_one.side_effect = [SimpleNamespace(modified_count=1), SimpleNamespace(modified_count=0)]
        await news.offer_on_join(self.guild, self.client)
        await news.offer_on_join(self.guild, self.client)
        self.source.follow.assert_not_awaited()
        self.guild.webhooks.assert_not_awaited()
        self.write.assert_not_awaited()
        self.assertEqual(self.settings, {})
        self.chats[71].send.assert_awaited_once()
        self.chats[72].send.assert_not_awaited()
        call = self.chats[71].send.await_args
        self.assertEqual(call.args[0], news.text("offer").format("<#71>"))
        self.assertNotIn(news.text("connected").format("<#71>"), call.args[0])
        self.assertTrue(call.kwargs["silent"])
        self.assertEqual(call.kwargs["allowed_mentions"].to_dict()["parse"], [])
        buttons = call.kwargs["view"].children
        self.assertEqual([b.label for b in buttons], ["Подписаться", "Сменить канал", "Закрыть"])
        self.assertEqual(buttons[0].custom_id, news.PREFIX + "subscribe:71")
        self.assertEqual(buttons[1].custom_id, news.PREFIX + "change:0")
        self.assertEqual(self.db.update_one.await_args.args[0][news.WEBHOOK], {"$exists": False})
        self.assertEqual(list(self.db.update_one.await_args.args[1]["$set"]), [news.OFFER])
        close = self.event(buttons[2].custom_id)
        await news.handle_interaction(close)
        close.delete_original_response.assert_awaited_once()
        self.source.follow.assert_not_awaited()
        self.write.assert_not_awaited()

    async def test_explicit_subscription_removes_system_follow_notice(self):
        self.client.user = SimpleNamespace(id=100)
        notice = SimpleNamespace(
            type=discord.MessageType.channel_follow_add,
            author=SimpleNamespace(id=100), delete=AsyncMock(),
        )

        async def history(limit=20):
            yield notice

        self.chats[71].history = Mock(return_value=history())
        self.db.update_one.return_value = SimpleNamespace(modified_count=1)
        await news.offer_on_join(self.guild, self.client)
        notice.delete.assert_not_awaited()
        self.admin_perms.manage_webhooks = False
        subscribe = self.event(self.chats[71].send.await_args.kwargs["view"].children[0].custom_id)
        await news.handle_interaction(subscribe)
        self.source.follow.assert_awaited_once_with(destination=self.chats[71])
        self.assertEqual(self.settings, {news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71, ann.SOURCE_SETTING: "admin"})
        self.assertEqual(subscribe.edit_original_response.await_args.kwargs["content"],
                         news.text("connected").format("<#71>"))
        subscribe.message.delete.assert_awaited_once()
        notice.delete.assert_awaited_once()

    async def test_startup_replay_and_source_guild_are_skipped(self):
        self.guild.me.joined_at -= timedelta(days=1)
        await news.offer_on_join(self.guild, self.client)
        self.guild.me.joined_at = discord.utils.utcnow()
        self.guild.id = news.SOURCE_GUILD
        await news.offer_on_join(self.guild, self.client)
        self.db.update_one.assert_not_awaited()
        self.chats[71].send.assert_not_awaited()
        self.source.follow.assert_not_awaited()

    async def test_join_skips_existing_subscription(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71})
        self.db.update_one.return_value = SimpleNamespace(modified_count=0)
        await news.offer_on_join(self.guild, self.client)
        self.chats[71].send.assert_not_awaited()
        self.source.follow.assert_not_awaited()
        self.hook.delete.assert_not_awaited()
        self.write.assert_not_awaited()

    async def test_channel_order_and_filters(self):
        first, second = self.chats.values()
        for name in ("rules", "server-logs", "новости", "админ-чат"):
            first.name = name
            self.assertIs(news.suggested_channel(self.guild), second)
        first.name = "general"
        first.is_nsfw.return_value = True
        self.assertIs(news.suggested_channel(self.guild), second)
        first.is_nsfw.return_value = False
        self.guild.rules_channel = first
        self.assertIs(news.suggested_channel(self.guild), second)
        self.public.view_channel = False
        self.assertIsNone(news.suggested_channel(self.guild))
        self.public.view_channel = True
        self.bot_perms.manage_webhooks = False
        await news.offer_on_join(self.guild, self.client)
        self.db.update_one.assert_not_awaited()
        second.send.assert_not_awaited()

    async def test_change_channel_unfollows_old_and_follows_new(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71, ann.SOURCE_SETTING: "initial"})
        self.source.follow.return_value = self.new_hook
        menu = await self.act("change:333", private=True)
        select = menu.edit_original_response.await_args.kwargs["view"].children[0]
        self.assertEqual(select.custom_id, news.PREFIX + "select:333")
        offer = await self.act("select:333", private=True, value=72)
        self.hook.delete.assert_not_awaited()
        self.source.follow.assert_not_awaited()
        button = offer.edit_original_response.await_args.kwargs["view"].children[0]
        self.assertEqual(button.custom_id, news.PREFIX + "subscribe:72:333")
        await news.handle_interaction(self.event(button.custom_id, private=True))
        self.hook.delete.assert_awaited_once()
        self.source.follow.assert_awaited_once_with(destination=self.chats[72])
        self.assertEqual(self.settings[ann.CHANNEL_SETTING], 72)
        self.assertEqual(self.settings[ann.SOURCE_SETTING], "admin")
        self.assertEqual(self.settings[news.WEBHOOK], 334)
        close = await self.act("close:0", private=True)
        close.delete_original_response.assert_awaited_once()
        self.source.follow.assert_awaited_once()

    async def test_change_button_from_public_panel_removes_prompt(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71})
        event = await self.act("change:333")
        event.message.delete.assert_awaited_once()
        self.hook.delete.assert_not_awaited()

    async def test_select_without_subscription_waits_for_explicit_click(self):
        selected = await self.act("select:0", private=True, value=72)
        self.source.follow.assert_not_awaited()
        self.write.assert_not_awaited()
        view = selected.edit_original_response.await_args.kwargs["view"]
        self.assertEqual(view.children[0].custom_id, news.PREFIX + "subscribe:72")
        self.source.follow.return_value = self.new_hook
        await news.handle_interaction(self.event(view.children[0].custom_id, private=True))
        self.source.follow.assert_awaited_once_with(destination=self.chats[72])
        self.assertEqual(self.settings[news.WEBHOOK], 334)
        self.assertEqual(self.settings[ann.CHANNEL_SETTING], 72)

    async def test_permissions_rechecked_on_click(self):
        self.admin_perms.manage_guild = False
        denied = await self.act("subscribe:71")
        denied.response.send_message.assert_awaited_once_with(news.text("denied"), ephemeral=True)
        self.admin_perms.manage_guild = True
        self.admin_perms.view_channel = False
        await self.act("subscribe:71", private=True)
        self.admin_perms.view_channel = True
        for key in ("view_channel", "send_messages", "embed_links", "manage_webhooks"):
            setattr(self.bot_perms, key, False)
            await self.act("subscribe:71")
            setattr(self.bot_perms, key, True)
        await self.act("subscribe:999", private=True)
        await self.act("subscribe:72", channel_id=71)
        await self.act("select:0", value=71)
        foreign = self.event(news.PREFIX + "subscribe:71")
        foreign.message.author.id = 99
        await news.handle_interaction(foreign)
        foreign.response.defer.assert_not_awaited()
        self.source.follow.assert_not_awaited()
        self.write.assert_not_awaited()

    async def test_existing_follow_is_reused_on_explicit_click(self):
        self.guild.webhooks.return_value = [self.hook]
        await self.act("subscribe:71")
        self.source.follow.assert_not_awaited()
        self.assertEqual(self.settings[news.WEBHOOK], 333)
        self.hook.delete.assert_not_awaited()

    async def test_concurrent_and_repeated_clicks_create_one_follow(self):
        async def follow(*, destination):
            await asyncio.sleep(0)
            return self.hook

        self.source.follow.side_effect = follow
        clicks = await asyncio.gather(self.act("subscribe:71"), self.act("subscribe:71", private=True))
        repeat = await self.act("subscribe:71")
        for click in (*clicks, repeat):
            self.assertEqual(click.edit_original_response.await_args.kwargs["content"],
                             news.text("connected").format("<#71>"))
        self.source.follow.assert_awaited_once_with(destination=self.chats[71])
        self.write.assert_awaited_once()
        self.assertEqual(self.settings[news.WEBHOOK], 333)
        self.hook.delete.assert_not_awaited()

    async def test_old_offer_does_not_move_or_replace_existing_follow(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71})
        for action in ("subscribe:72", "subscribe:72:332"):
            attempt = await self.act(action, private=True)
            self.assertEqual(attempt.edit_original_response.await_args.kwargs["content"], news.text("stale"))
        self.client.fetch_webhook.assert_not_awaited()
        self.hook.delete.assert_not_awaited()
        self.source.follow.assert_not_awaited()
        self.write.assert_not_awaited()

    async def test_discord_error_leaves_retry_button_and_no_subscription(self):
        error = discord.HTTPException(SimpleNamespace(status=500, reason="boom"), "boom")
        self.source.follow.side_effect = [error, self.hook]
        with self.assertLogs(news.log, "ERROR"):
            first = await self.act("subscribe:71")
        response = first.edit_original_response.await_args.kwargs
        self.assertEqual(response["content"], news.text("subscribe_failed").format("<#71>"))
        retry = response["view"].children[0]
        self.assertEqual(retry.label, "Подписаться")
        self.assertEqual(retry.custom_id, news.PREFIX + "subscribe:71")
        self.assertEqual(self.settings, {})
        self.write.assert_not_awaited()
        second = self.event(retry.custom_id, private=True)
        await news.handle_interaction(second)
        self.assertEqual(second.edit_original_response.await_args.kwargs["content"],
                         news.text("connected").format("<#71>"))
        self.assertEqual(self.source.follow.await_count, 2)
        self.write.assert_awaited_once()
        self.assertEqual(self.settings[news.WEBHOOK], 333)

    async def test_forbidden_keeps_offer_available(self):
        self.guild.webhooks.side_effect = discord.Forbidden(SimpleNamespace(status=403, reason="forbidden"), "no")
        event = await self.act("subscribe:71", private=True)
        response = event.edit_original_response.await_args.kwargs
        self.assertEqual(response["content"], news.text("unavailable"))
        self.assertEqual(response["view"].children[0].custom_id, news.PREFIX + "subscribe:71")
        self.source.follow.assert_not_awaited()
        self.write.assert_not_awaited()

    async def test_retry_after_timeout_finds_follow_already_created_by_discord(self):
        self.guild.webhooks.side_effect = [[], [self.hook]]
        self.source.follow.side_effect = TimeoutError
        with self.assertLogs(news.log, "ERROR"):
            first = await self.act("subscribe:71", private=True)
        self.write.assert_not_awaited()
        retry = first.edit_original_response.await_args.kwargs["view"].children[0]
        await news.handle_interaction(self.event(retry.custom_id, private=True))
        self.source.follow.assert_awaited_once_with(destination=self.chats[71])
        self.hook.delete.assert_not_awaited()
        self.write.assert_awaited_once()
        self.assertEqual(self.settings[news.WEBHOOK], 333)

    async def test_unsubscribe_from_settings_removes_only_current_webhook_once(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71, ann.SOURCE_SETTING: "initial"})
        settings = self.event(ann.OPEN)
        await news.handle_interaction(settings)
        view = settings.edit_original_response.await_args.kwargs["view"]
        unsubscribe = next(item for item in view.children if item.label == "Отписаться")
        self.assertEqual(unsubscribe.custom_id, news.PREFIX + "unsubscribe:333")
        self.hook.delete.assert_not_awaited()
        first = self.event(unsubscribe.custom_id, private=True)
        await news.handle_interaction(first)
        self.assertEqual(first.edit_original_response.await_args.kwargs["content"],
                         news.text("disconnected").format("<#71>"))
        await self.act("unsubscribe:333", private=True)
        self.hook.delete.assert_awaited_once()
        self.write.assert_awaited_once_with(42, {"$unset": {news.WEBHOOK: ""}})
        self.assertNotIn(news.WEBHOOK, self.settings)
        self.source.follow.assert_not_awaited()

    async def test_unsubscribe_rejects_missing_permissions_stale_or_unrelated_webhook(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71})
        self.admin_perms.manage_guild = False
        await self.act("unsubscribe:333", private=True)
        self.admin_perms.manage_guild = True
        await self.act("unsubscribe:332", private=True)
        self.client.fetch_webhook.assert_not_awaited()
        self.hook.source_channel.id = 777
        await self.act("unsubscribe:333", private=True)
        self.hook.delete.assert_not_awaited()
        self.write.assert_not_awaited()

    async def test_unsubscribe_failure_keeps_webhook_for_retry(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71})
        self.hook.delete.side_effect = [discord.HTTPException(SimpleNamespace(status=500, reason="boom"), "boom"), None]
        with self.assertLogs(news.log, "ERROR"):
            first = await self.act("unsubscribe:333", private=True)
        self.write.assert_not_awaited()
        self.assertEqual(self.settings[news.WEBHOOK], 333)
        response = first.edit_original_response.await_args.kwargs
        self.assertEqual(response["content"], news.text("unsubscribe_failed"))
        await news.handle_interaction(self.event(response["view"].children[0].custom_id, private=True))
        self.assertNotIn(news.WEBHOOK, self.settings)

    async def test_native_follow_on_another_channel_is_not_moved_or_duplicated(self):
        self.guild.webhooks.return_value = [self.hook]
        attempt = await self.act("subscribe:72", private=True)
        self.assertEqual(attempt.edit_original_response.await_args.kwargs["content"], news.text("stale"))
        self.source.follow.assert_not_awaited()
        self.hook.delete.assert_not_awaited()
        self.write.assert_not_awaited()

    async def test_unrelated_hook_cannot_be_moved(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71})
        self.hook.source_channel.id = 777
        await self.act("subscribe:72:333", private=True)
        self.hook.delete.assert_not_awaited()
        self.source.follow.assert_not_awaited()
        self.write.assert_not_awaited()

    async def test_closed_or_mismatched_offer_does_not_subscribe(self):
        close = await self.act("close:0")
        close.delete_original_response.assert_awaited_once()
        await self.act("confirm:72", channel_id=71)
        await self.act("confirm:72", private=False, channel_id=72)
        self.source.follow.assert_not_awaited()
        self.write.assert_not_awaited()

    async def test_settings_open_then_subscribe_with_uncached_source(self):
        self.settings[ann.CHANNEL_SETTING] = 72
        self.client.get_channel.return_value = None
        self.client.fetch_channel = AsyncMock(return_value=self.source)
        for action in (news.start_button().custom_id, ann.OPEN):
            event = self.event(action)
            await news.handle_interaction(event)
            view = event.edit_original_response.await_args.kwargs["view"]
            self.assertEqual(view.children[0].custom_id, news.PREFIX + "subscribe:72")
        self.client.fetch_channel.assert_not_awaited()
        self.source.follow.assert_not_awaited()
        self.write.assert_not_awaited()
        self.source.follow.return_value = self.new_hook
        await self.act("subscribe:72", private=True)
        self.client.fetch_channel.assert_awaited_once_with(news.SOURCE_CHANNEL)
        self.source.follow.assert_awaited_once_with(destination=self.chats[72])
        self.assertEqual(self.settings[news.WEBHOOK], 334)

    async def test_existing_settings_button_handles_externally_moved_follow(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71})
        self.hook.channel_id = 72
        event = self.event(ann.OPEN)
        await news.handle_interaction(event)
        self.assertEqual(event.edit_original_response.await_args.kwargs["content"], news.text("connected").format("<#72>"))
        self.assertEqual(self.settings[ann.CHANNEL_SETTING], 72)
        stale = self.event(ann.SELECT, private=True, value=71)
        await news.handle_interaction(stale)
        self.assertEqual(self.settings[ann.CHANNEL_SETTING], 72)
        self.source.follow.assert_not_awaited()
        self.hook.delete.assert_not_awaited()

    async def test_deleted_subscription_cannot_be_recreated_by_move(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71})
        self.client.fetch_webhook.side_effect = discord.NotFound(SimpleNamespace(status=404, reason="gone"), "gone")
        await self.act("subscribe:72:333", private=True)
        self.assertNotIn(news.WEBHOOK, self.settings)
        self.assertEqual(self.settings[ann.CHANNEL_SETTING], 71)
        self.source.follow.assert_not_awaited()

    async def test_failed_write_rolls_back_move(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71})
        self.source.follow.side_effect = [self.new_hook, self.restored]
        self.write.side_effect = ConnectionError
        with self.assertLogs(news.log, "ERROR"):
            await self.act("subscribe:72:333", private=True)
        self.hook.delete.assert_awaited_once()
        self.new_hook.delete.assert_awaited_once()
        self.assertEqual([c.kwargs["destination"] for c in self.source.follow.await_args_list],
                         [self.chats[72], self.chats[71]])

    async def test_failed_follow_restores_previous_channel(self):
        self.settings.update({news.WEBHOOK: 333, ann.CHANNEL_SETTING: 71})
        error = discord.HTTPException(SimpleNamespace(status=500, reason="boom"), "boom")
        self.source.follow.side_effect = [error, self.restored]
        with self.assertLogs(news.log, "ERROR"):
            await self.act("subscribe:72:333", private=True)
        self.hook.delete.assert_awaited_once()
        self.assertEqual([c.kwargs["destination"] for c in self.source.follow.await_args_list],
                         [self.chats[72], self.chats[71]])
        self.assertEqual(self.settings[news.WEBHOOK], 335)
        self.assertEqual(self.settings[ann.CHANNEL_SETTING], 71)

    async def test_failed_write_rolls_back_creation(self):
        self.write.side_effect = ConnectionError
        with self.assertLogs(news.log, "ERROR"):
            await self.act("subscribe:71", private=True)
        self.source.follow.assert_awaited_once_with(destination=self.chats[71])
        self.hook.delete.assert_awaited_once()

    async def test_settings_reload_does_not_send_installation_messages(self):
        bot = commands.Bot(command_prefix="!", intents=discord.Intents.none())
        async with bot:
            await bot.load_extension("cogs.settings")
            await bot.reload_extension("cogs.settings")
            self.assertEqual(len(bot.extra_events["on_guild_join"]), 1)
            self.assertEqual(len(bot.extra_events["on_interaction"]), 1)
            self.db.update_one.assert_not_awaited()
            self.source.follow.assert_not_awaited()
