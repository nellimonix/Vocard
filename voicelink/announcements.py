import hashlib
import json
import logging
from copy import deepcopy

import discord
from discord.http import Route

from .language import LangHandler
from .mongodb import MongoDBHandler


log = logging.getLogger(__name__)
CHANNEL_SETTING = "announcement_channel_id"
SOURCE_SETTING = "announcement_channel_source"
OPEN = "yamusic:announcements:open"
SELECT = "yamusic:announcements:channel"


def can_post(guild: discord.Guild, channel: discord.abc.GuildChannel | None) -> bool:
    if not isinstance(channel, discord.TextChannel) or channel.guild.id != guild.id:
        return False
    if channel.type != discord.ChannelType.text or guild.me is None:
        return False
    permissions = channel.permissions_for(guild.me)
    return permissions.view_channel and permissions.send_messages and permissions.embed_links


async def announcement_channel(guild: discord.Guild) -> discord.TextChannel | None:
    settings = await MongoDBHandler.get_settings(guild.id, force_refresh=True)
    channel_id = settings.get(CHANNEL_SETTING)
    if not isinstance(channel_id, int) or isinstance(channel_id, bool) or not 0 < channel_id < 2**63:
        return None
    channel = guild.get_channel(channel_id)
    return channel if can_post(guild, channel) else None


async def prepare_announcement(
    guild: discord.Guild, template: dict,
) -> tuple[discord.TextChannel, dict] | None:
    channel = await announcement_channel(guild)
    if channel is None:
        return None
    payload = deepcopy(template)
    payload["allowed_mentions"] = {"parse": []}
    payload["flags"] = discord.MessageFlags(suppress_notifications=True).value
    rows = payload.setdefault("components", [])
    if not any(item.get("custom_id") == OPEN for row in rows for item in row["components"]):
        rows.append({"type": 1, "components": [settings_button().to_component_dict()]})
    return channel, payload


async def deliver_approved(
    guild: discord.Guild, campaign: str, template: dict, deliveries,
) -> int | None:
    prepared = await prepare_announcement(guild, template)
    if prepared is None:
        return None
    channel, payload = prepared
    key = f"{campaign}:{guild.id}"
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    claim = await deliveries.find_one_and_update(
        {"_id": key, "status": "approved", "payload_sha256": digest, "channel_id": channel.id},
        {"$set": {"status": "sending"}, "$currentDate": {"started_at": True}},
    )
    if claim is None:
        return None
    payload["nonce"] = hashlib.sha256(key.encode()).hexdigest()[:24]
    payload["enforce_nonce"] = True
    try:
        sent = await guild._state.http.request(
            Route("POST", "/channels/{channel_id}/messages", channel_id=channel.id), json=payload,
        )
    except Exception:
        await deliveries.update_one(
            {"_id": key, "status": "sending"},
            {"$set": {"status": "review"}, "$currentDate": {"updated_at": True}},
        )
        raise
    message_id = int(sent["id"])
    await deliveries.update_one(
        {"_id": key, "status": "sending"},
        {"$set": {"status": "sent", "message_id": message_id}, "$currentDate": {"sent_at": True}},
    )
    return message_id


def text(key: str) -> str:
    return LangHandler._get_lang("RU", f"settings.announcements.{key}")


def settings_button(*, row: int = 0) -> discord.ui.Button:
    return discord.ui.Button(
        label=text("open"), custom_id=OPEN, style=discord.ButtonStyle.secondary, row=row,
    )


def settings_menu(current: discord.TextChannel | None = None) -> discord.ui.View:
    view = discord.ui.View()
    view.add_item(discord.ui.ChannelSelect(
        custom_id=SELECT, placeholder=text("choose"),
        channel_types=[discord.ChannelType.text], min_values=1, max_values=1, row=0,
        default_values=[current] if current else [],
    ))
    return view


async def handle_announcement_settings(interaction: discord.Interaction) -> None:
    if interaction.type != discord.InteractionType.component or not interaction.guild:
        return
    data = interaction.data or {}
    action = data.get("custom_id")
    if action not in (OPEN, SELECT):
        return
    message = interaction.message
    if not message or message.author.id != interaction.application_id:
        return
    if action != OPEN and not message.flags.ephemeral:
        return

    guild = interaction.guild
    await interaction.response.defer(ephemeral=True, thinking=action == OPEN)
    view = None
    try:
        if not interaction.permissions.manage_guild:
            response = text("denied")
        elif action == OPEN:
            current = await announcement_channel(guild)
            if current and not current.permissions_for(interaction.user).view_channel:
                current = None
            view = settings_menu(current)
            response = text("prompt")
        else:
            values = data.get("values") or []
            raw_id = values[0] if isinstance(values, list) and len(values) == 1 else None
            channel = None
            if isinstance(raw_id, str) and raw_id.isdecimal() and len(raw_id) <= 19:
                channel = guild.get_channel(int(raw_id))
            if not can_post(guild, channel) or not channel.permissions_for(interaction.user).view_channel:
                response = text("unavailable")
                view = settings_menu()
            elif await MongoDBHandler.update_settings(
                guild.id, {"$set": {CHANNEL_SETTING: channel.id, SOURCE_SETTING: "admin"}}
            ):
                response = text("saved").format(channel.mention)
            else:
                response = text("failed")
    except ConnectionError:
        log.exception("Announcement settings unavailable for guild %s", guild.id)
        response = text("failed")
    await interaction.edit_original_response(
        content=response, view=view, allowed_mentions=discord.AllowedMentions.none(),
    )
