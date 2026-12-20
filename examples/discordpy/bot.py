"""A minimal discord.py bot attached to dgw: "!ping" gets "pong" back.

Run with:

    AMQP_URL=amqp://dgw-bootstrap:<password>@localhost:5672/dgw-bootstrap \
    DGW_BOT_KEY=<bot key> python bot.py

Or pass DISCORD_TOKEN and JOIN_KEY on every run. The client uses the
bot key from the register reply for later requests.
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys

import discord
from dgw import Options
from dgw_discord_py import attach_discord_py


def required(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        print(f"{name} is required", file=sys.stderr)
        sys.exit(2)
    return value


async def main() -> None:
    intents = discord.Intents.none()
    intents.guilds = True
    intents.guild_messages = True
    intents.message_content = True

    client = discord.Client(intents=intents)

    @client.event
    async def on_ready() -> None:
        print(f'ready as {client.user} (guilds={len(client.guilds)}); say "!ping"', flush=True)

    @client.event
    async def on_message(message: discord.Message) -> None:
        if message.author.bot or message.content != "!ping":
            return
        await message.reply("pong")

    bot_key = os.environ.get("DGW_BOT_KEY", "")
    opts = Options(
        amqp_url=required("AMQP_URL"),
        bot_key=bot_key,
        token="" if bot_key else required("DISCORD_TOKEN"),
        join_key="" if bot_key else required("JOIN_KEY"),
        namespace=os.environ.get("NAMESPACE", "dgw"),
        service=os.environ.get("SERVICE", "discordpy-example"),
        events=["MESSAGE_CREATE"],
    )

    attached = await attach_discord_py(client, opts)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    await stop.wait()
    await attached.close()


if __name__ == "__main__":
    asyncio.run(main())
