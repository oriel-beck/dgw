"""Attach a discord.py Client to dgw without opening a Gateway WebSocket."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import aiohttp
import discord
import discord.http

from .client import Client as DgwClient, EventMeta, Options, connect

_INTENT_BITS: list[tuple[int, str]] = [
    (1 << 0, "GUILDS"),
    (1 << 1, "GUILD_MEMBERS"),
    (1 << 2, "GUILD_MODERATION"),
    (1 << 3, "GUILD_EMOJIS_AND_STICKERS"),
    (1 << 4, "GUILD_INTEGRATIONS"),
    (1 << 5, "GUILD_WEBHOOKS"),
    (1 << 6, "GUILD_INVITES"),
    (1 << 7, "GUILD_VOICE_STATES"),
    (1 << 8, "GUILD_PRESENCES"),
    (1 << 9, "GUILD_MESSAGES"),
    (1 << 10, "GUILD_MESSAGE_REACTIONS"),
    (1 << 11, "GUILD_MESSAGE_TYPING"),
    (1 << 12, "DIRECT_MESSAGES"),
    (1 << 13, "DIRECT_MESSAGE_REACTIONS"),
    (1 << 14, "DIRECT_MESSAGE_TYPING"),
    (1 << 15, "MESSAGE_CONTENT"),
    (1 << 16, "GUILD_SCHEDULED_EVENTS"),
    (1 << 20, "AUTO_MODERATION_CONFIGURATION"),
    (1 << 21, "AUTO_MODERATION_EXECUTION"),
    (1 << 24, "GUILD_MESSAGE_POLLS"),
    (1 << 25, "DIRECT_MESSAGE_POLLS"),
]


def intent_names_from_value(value: int) -> list[str]:
    return [name for bit, name in _INTENT_BITS if value & bit]


@dataclass
class AttachedDiscordPy:
    bot: DgwClient
    client: discord.Client

    async def close(self) -> None:
        await self.bot.close()
        await self.client.close()


async def attach_discord_py(
    client: discord.Client,
    opts: Options,
    *,
    load_ready: bool = True,
    shard: int = 0,
    shards: int = 1,
) -> AttachedDiscordPy:
    """Attach a discord.py Client to dgw.

    - Connects to RabbitMQ via `dgw.connect`
    - Points `discord.http.Route.BASE` and `client.http` at dgw's REST proxy
    - Loads `GET /dgw/v1/ready` into `client._connection`
    - Feeds incoming RabbitMQ events into `client._connection.parsers`
    """
    if not opts.intents:
        opts.intents = intent_names_from_value(client.intents.value)

    await client._async_setup_hook()
    bot = await connect(opts)

    if bot.rest_url and bot.rest_secret:
        discord.http.Route.BASE = bot.rest_url.rstrip("/")
        client.http.token = bot.rest_secret
        if not isinstance(getattr(client.http, "_global_over", None), asyncio.Event):
            client.http._global_over = asyncio.Event()
            client.http._global_over.set()
        if not isinstance(getattr(client.http, "_HTTPClient__session", None), aiohttp.ClientSession):
            client.http._HTTPClient__session = aiohttp.ClientSession()

    state = client._connection
    parsers = state.parsers

    if load_ready and bot.rest_url and bot.rest_secret:
        lines = await bot.ready(shard=shard, shards=shards)
        for line in lines:
            if line.t == "READY" and isinstance(line.d.get("user"), dict):
                line.d["user"].setdefault("avatar", None)
                line.d["user"].setdefault("discriminator", "0")
                line.d.setdefault("application", {"id": bot.application_id, "flags": 0})
            parser = parsers.get(line.t)
            if parser is not None:
                parser(line.d)

    async def _on_event(data: dict[str, Any], meta: EventMeta) -> None:
        parser = parsers.get(meta.name)
        if parser is not None:
            parser(data)

    bot.on("*", _on_event)
    if not load_ready:
        if not isinstance(getattr(client, "_ready", None), asyncio.Event):
            client._ready = asyncio.Event()
        client._ready.set()
        client.dispatch("ready")

    return AttachedDiscordPy(bot=bot, client=client)
