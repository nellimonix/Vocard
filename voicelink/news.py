import asyncio
import logging
import re
from weakref import WeakValueDictionary

import discord
from pymongo.errors import PyMongoError

from . import announcements as ann
from .language import LangHandler
from .mongodb import MongoDBHandler


log = logging.getLogger(__name__)
SOURCE_GUILD = 1180276833095262340
SOURCE_CHANNEL = 1180279355847491704
WEBHOOK = "news_webhook_id"
OFFER = "news_offer_install"
PREFIX = "yamusic:news:"
_action = re.compile(re.escape(PREFIX) + r"(start|change|confirm|select|close|unsubscribe):([0-9]{1,19})")
_subscribe = re.compile(re.escape(PREFIX) + r"subscribe:([0-9]{1,19})(?::([0-9]{1,19}))?")
_locks = WeakValueDictionary()
_service = re.compile(
    r"правил|анонс|новост|объявлен|жалоб|тикет|верифик|приветств|архив|модерац|админ|приват|"
    r"rules|news|announce|audit|ticket|verify|welcome|archive|staff|admin|private|(?:^|[\W_])(?:logs?|логи?)(?:$|[\W_])",
    re.IGNORECASE,
)


def text(key):
    return LangHandler._get_lang("RU", f"settings.news.{key}")


def eligible(guild, channel):
    return (
        ann.can_post(guild, channel)
        and not channel.is_nsfw()
        and channel.permissions_for(guild.me).manage_webhooks
    )


def suggested_channel(guild, member=None):
    reserved = {
        getattr(guild, "rules_channel", None),
        getattr(guild, "public_updates_channel", None),
        getattr(guild, "safety_alerts_channel", None),
    }
    default_role = getattr(guild, "default_role", None)
    for category, channels in getattr(guild, "by_category", lambda: [])():
        if category and _service.search(category.name):
            continue
        for channel in channels:
            if channel in reserved or not eligible(guild, channel) or _service.search(channel.name):
                continue
            public = channel.permissions_for(default_role)
            if public.view_channel and public.send_messages and (member is None or can_view(member, channel)):
                return channel
    return None


def button(label, action, value=0, *, row=0):
    return discord.ui.Button(
        label=text(label), custom_id=f"{PREFIX}{action}:{value}", row=row,
        style=discord.ButtonStyle.primary if label in ("connect", "subscribe") else discord.ButtonStyle.secondary,
    )


def start_button():
    return button("connect", "start")


def offer_panel(channel, replacing=0, *, error=None):
    view = discord.ui.View()
    target = f"{channel.id}:{replacing}" if replacing else channel.id
    view.add_item(button("subscribe", "subscribe", target))
    view.add_item(button("change", "change", replacing))
    view.add_item(button("close", "close"))
    return text(error or "offer").format(channel.mention), view


def panel(channel, webhook_id):
    view = discord.ui.View()
    view.add_item(button("change", "change", webhook_id))
    view.add_item(button("unsubscribe", "unsubscribe", webhook_id))
    view.add_item(button("close", "close"))
    return text("connected").format(channel.mention), view


def picker(webhook_id, current=None, error=None):
    view = ann.settings_menu(current)
    view.children[0].custom_id = f"{PREFIX}select:{webhook_id}"
    view.add_item(button("close", "close", row=1))
    return text(error) if error else ann.text("prompt"), view


async def source_channel(client):
    source = client.get_channel(SOURCE_CHANNEL)
    if source is None:
        source = await client.fetch_channel(SOURCE_CHANNEL)
    if getattr(getattr(source, "guild", None), "id", None) != SOURCE_GUILD or getattr(source, "type", None) != discord.ChannelType.news:
        raise StaleSubscription
    return source


async def followers_in(guild, channel):
    hooks = await guild.webhooks() if guild.me.guild_permissions.manage_webhooks else await channel.webhooks()
    return [item for item in hooks if matches(item, guild)]


async def remove_follow_notice(client, channel, *, attempts=3):
    me = getattr(client, "user", None)
    if me is None or channel is None:
        return
    for attempt in range(max(1, attempts)):
        removed = False
        try:
            async for message in channel.history(limit=20):
                if (message.type == discord.MessageType.channel_follow_add
                        and message.author and message.author.id == me.id):
                    removed = True
                    try:
                        await message.delete()
                    except discord.HTTPException:
                        log.debug("Could not remove follow notice in channel %s", channel.id)
        except discord.HTTPException:
            log.debug("Could not inspect follow notices in channel %s", channel.id)
            return
        if removed or attempt + 1 >= attempts:
            return
        await asyncio.sleep(0.5)


async def subscribe_new(client, guild, channel):
    if not eligible(guild, channel):
        raise StaleSubscription
    followers = await followers_in(guild, channel)
    created = False
    if followers:
        if len(followers) != 1 or followers[0].channel_id != channel.id:
            raise StaleSubscription
        hook = followers[0]
    else:
        source_channel_obj = await source_channel(client)
        hook = await source_channel_obj.follow(destination=channel)
        created = True
    try:
        saved = await MongoDBHandler.update_settings(guild.id, {"$set": {
            ann.CHANNEL_SETTING: channel.id, ann.SOURCE_SETTING: "admin", WEBHOOK: hook.id,
        }})
        if not saved:
            raise ConnectionError
    except Exception:
        if created:
            try:
                await hook.delete()
            except (discord.HTTPException, ConnectionError, TimeoutError):
                log.exception("Could not roll back news follow for guild %s", guild.id)
        raise
    if created:
        await remove_follow_notice(client, channel)
    return hook


async def offer_on_join(guild, client=None):
    if guild.id == SOURCE_GUILD or guild.unavailable or not guild.me or not guild.me.joined_at:
        return
    joined = guild.me.joined_at
    if not -60 <= (discord.utils.utcnow() - joined).total_seconds() <= 600:
        return
    channel = suggested_channel(guild)
    if not channel or client is None:
        return
    install = int(joined.timestamp() * 1000)
    try:
        await MongoDBHandler.get_settings(guild.id)
        claim = await MongoDBHandler._settings_db.update_one(
            {"_id": guild.id, WEBHOOK: {"$exists": False},
             "$or": [{OFFER: {"$exists": False}}, {OFFER: {"$lt": install}}]},
            {"$set": {OFFER: install}},
        )
        if not claim.modified_count:
            return
        content, view = offer_panel(channel)
        await channel.send(
            content, view=view, silent=True, allowed_mentions=discord.AllowedMentions.none(),
            nonce=f"{guild.id:x}-{install // 1000:x}",
        )
    except (discord.HTTPException, PyMongoError, ConnectionError, TimeoutError):
        log.exception("News setup failed for guild %s", guild.id)


class StaleSubscription(Exception):
    pass


def matches(hook, guild):
    return (
        hook.guild_id == guild.id and hook.type == discord.WebhookType.channel_follower
        and getattr(hook.source_guild, "id", None) == SOURCE_GUILD
        and getattr(hook.source_channel, "id", None) == SOURCE_CHANNEL
    )


async def existing_hook(client, guild, hook_id):
    try:
        hook = await client.fetch_webhook(hook_id)
    except discord.NotFound:
        await MongoDBHandler.update_settings(guild.id, {"$unset": {WEBHOOK: ""}})
        raise StaleSubscription
    if not matches(hook, guild):
        raise StaleSubscription
    return hook


def can_view(member, channel):
    return channel.permissions_for(member).view_channel


async def move_follow(client, guild, hook, previous, channel):
    source = await source_channel(client)
    deleted_old = False
    created = None
    try:
        await hook.delete()
        deleted_old = True
        await remove_follow_notice(client, previous)
        created = await source.follow(destination=channel)
        await remove_follow_notice(client, channel)
        saved = await MongoDBHandler.update_settings(guild.id, {"$set": {
            ann.CHANNEL_SETTING: channel.id, ann.SOURCE_SETTING: "admin", WEBHOOK: created.id,
        }})
        if not saved:
            raise ConnectionError
        return created
    except Exception:
        if created is not None:
            try:
                await created.delete()
            except (discord.HTTPException, ConnectionError, TimeoutError):
                log.exception("Could not remove replacement news follow for guild %s", guild.id)
        if deleted_old:
            try:
                restored = await source.follow(destination=previous)
                await remove_follow_notice(client, previous)
            except Exception:
                log.exception("Could not restore news follow for guild %s", guild.id)
                try:
                    await MongoDBHandler.update_settings(guild.id, {
                        "$set": {ann.CHANNEL_SETTING: previous.id}, "$unset": {WEBHOOK: ""},
                    })
                except (ConnectionError, TimeoutError, PyMongoError):
                    log.exception("Could not clear stale news follow for guild %s", guild.id)
            else:
                try:
                    await MongoDBHandler.update_settings(guild.id, {"$set": {
                        ann.CHANNEL_SETTING: previous.id, ann.SOURCE_SETTING: "admin", WEBHOOK: restored.id,
                    }})
                except (ConnectionError, TimeoutError, PyMongoError):
                    log.exception("Could not restore news settings for guild %s", guild.id)
        raise


async def subscribe(interaction, channel, replacing, settings):
    guild = interaction.guild
    hook_id = settings.get(WEBHOOK, 0)
    if not eligible(guild, channel):
        return picker(hook_id, error="unavailable")
    if not can_view(interaction.user, channel):
        return text("denied"), None
    if replacing and replacing != hook_id:
        raise StaleSubscription
    if not hook_id:
        try:
            hook = await subscribe_new(interaction.client, guild, channel)
        except discord.Forbidden:
            return offer_panel(channel, error="unavailable")
        except (discord.HTTPException, discord.ClientException, ConnectionError, TimeoutError, PyMongoError):
            log.exception("News follow failed for guild %s", guild.id)
            return offer_panel(channel, error="subscribe_failed")
        return panel(channel, hook.id)
    if not replacing and settings.get(ann.CHANNEL_SETTING) != channel.id:
        raise StaleSubscription
    hook = await existing_hook(interaction.client, guild, hook_id)
    if hook.channel_id != settings.get(ann.CHANNEL_SETTING):
        raise StaleSubscription
    if hook.channel_id == channel.id:
        return panel(channel, hook.id)
    previous = guild.get_channel(hook.channel_id)
    if not previous or not can_view(interaction.user, previous):
        return text("denied"), None
    if any(matches(other, guild) for other in await channel.webhooks()):
        raise StaleSubscription
    moved = await move_follow(interaction.client, guild, hook, previous, channel)
    return panel(channel, moved.id)


async def unsubscribe(interaction, hook_id, settings):
    guild = interaction.guild
    if not hook_id or hook_id != settings.get(WEBHOOK):
        raise StaleSubscription
    channel = guild.get_channel(settings.get(ann.CHANNEL_SETTING, 0))
    if not channel or not can_view(interaction.user, channel):
        return text("denied"), None
    try:
        hook = await existing_hook(interaction.client, guild, hook_id)
        if hook.channel_id != channel.id:
            raise StaleSubscription
        await hook.delete()
    except (discord.HTTPException, discord.ClientException, ConnectionError, TimeoutError):
        log.exception("News unfollow failed for guild %s", guild.id)
        view = discord.ui.View()
        view.add_item(button("unsubscribe", "unsubscribe", hook_id))
        view.add_item(button("close", "close"))
        return text("unsubscribe_failed"), view
    if not await MongoDBHandler.update_settings(guild.id, {"$unset": {WEBHOOK: ""}}):
        raise ConnectionError
    return text("disconnected").format(channel.mention), None


async def _route(interaction, action, value, settings, replacing=0):
    guild = interaction.guild
    hook_id = settings.get(WEBHOOK, 0)
    if action == "subscribe":
        return await subscribe(interaction, guild.get_channel(value), replacing, settings)
    if action == "unsubscribe":
        return await unsubscribe(interaction, value, settings)
    if action in ("start", "open"):
        if hook_id:
            hook = await existing_hook(interaction.client, guild, hook_id)
            current = guild.get_channel(hook.channel_id)
            if not current or not can_view(interaction.user, current):
                return text("denied"), None
            if current.id != settings.get(ann.CHANNEL_SETTING):
                if not await MongoDBHandler.update_settings(guild.id, {"$set": {
                    ann.CHANNEL_SETTING: current.id, ann.SOURCE_SETTING: "admin",
                }}):
                    raise ConnectionError
            return panel(current, hook_id)
        current = guild.get_channel(settings.get(ann.CHANNEL_SETTING, 0))
        if not eligible(guild, current) or not can_view(interaction.user, current):
            current = suggested_channel(guild, interaction.user)
        if not current:
            return picker(0)
        return offer_panel(current)
    if action == "change":
        if value != hook_id:
            raise StaleSubscription
        current = guild.get_channel(settings.get(ann.CHANNEL_SETTING, 0)) if hook_id else None
        if current and not can_view(interaction.user, current):
            return text("denied"), None
        return picker(hook_id, current)
    if value != hook_id:
        raise StaleSubscription
    values = interaction.data.get("values")
    if (not isinstance(values, list) or len(values) != 1
            or not isinstance(values[0], str) or not re.fullmatch(r"[0-9]{1,19}", values[0])):
        return picker(hook_id, error="unavailable")
    channel = guild.get_channel(int(values[0]))
    if not eligible(guild, channel):
        return picker(hook_id, error="unavailable")
    if not can_view(interaction.user, channel):
        return text("denied"), None
    return offer_panel(channel, hook_id)


async def _close_panel(interaction, private):
    await interaction.response.defer()
    try:
        await interaction.delete_original_response()
    except discord.HTTPException:
        if not private:
            try:
                await interaction.message.delete()
            except discord.HTTPException:
                log.warning("Could not remove news prompt")


async def handle_interaction(interaction: discord.Interaction):
    if interaction.type != discord.InteractionType.component or not interaction.guild:
        return
    custom_id = (interaction.data or {}).get("custom_id", "")
    match = _action.fullmatch(custom_id)
    subscribe_match = _subscribe.fullmatch(custom_id)
    legacy = custom_id in (ann.OPEN, ann.SELECT)
    if not match and not subscribe_match and not legacy:
        return
    message = interaction.message
    if not message or message.author.id != interaction.application_id:
        return
    replacing = 0
    if subscribe_match:
        action, value = "subscribe", int(subscribe_match[1])
        replacing = int(subscribe_match[2] or 0)
    elif match:
        action, value = match[1], int(match[2])
    elif custom_id == ann.OPEN:
        action, value = "open", 0
    else:
        action, value = "select", 0
    private = message.flags.ephemeral
    if not private and (action in ("select", "unsubscribe") or replacing):
        return
    if not private and action in ("confirm", "subscribe") and interaction.channel_id != value:
        return
    if not interaction.permissions.manage_guild:
        await interaction.response.send_message(text("denied"), ephemeral=True)
        return
    if action in ("close", "confirm"):
        await _close_panel(interaction, private)
        return
    await interaction.response.defer(ephemeral=True, thinking=not private)
    guild = interaction.guild
    lock = _locks.setdefault(guild.id, asyncio.Lock())
    try:
        async with lock:
            settings = await MongoDBHandler.get_settings(guild.id, force_refresh=True)
            content, view = await _route(interaction, action, value, settings, replacing)
    except StaleSubscription:
        content, view = text("stale"), None
    except discord.Forbidden:
        content, view = text("unavailable"), None
    except (discord.HTTPException, discord.ClientException, ConnectionError, TimeoutError, PyMongoError):
        log.exception("News setup failed for guild %s", guild.id)
        content, view = text("failed"), None
    await interaction.edit_original_response(content=content, view=view, allowed_mentions=discord.AllowedMentions.none())
    if not private and action in ("change", "subscribe") and view is not None:
        try:
            await message.delete()
        except discord.HTTPException:
            log.warning("Could not remove news prompt for guild %s", guild.id)
