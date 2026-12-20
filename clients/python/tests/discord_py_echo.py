"""E2E echo bot using discord.py attached via dgw.discord_py."""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from pathlib import Path

import discord

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dgw import Options
from dgw.discord_py import attach_discord_py


async def main() -> None:
    env = os.environ
    intents = discord.Intents.none()
    intents.guilds = True
    intents.guild_messages = True
    intents.message_content = True

    client = discord.Client(intents=intents)

    @client.event
    async def on_ready() -> None:
        uid = client.user.id if client.user else 0
        print(f"ready guilds={len(client.guilds)} user={uid}", flush=True)

    @client.event
    async def on_message(message: discord.Message) -> None:
        if message.content == "!ping":
            try:
                await message.channel.send("pong")
            except KeyError:
                # fakediscord returns a minimal 200 body rather than a full Message object.
                pass
            print(f"replied {message.id}", flush=True)

    @client.event
    async def on_error(event: str, *args, **kwargs) -> None:
        import traceback
        traceback.print_exc(file=sys.stderr)

    attached = await attach_discord_py(
        client,
        Options(
            amqp_url=env.get("AMQP_URL", ""),
            bot_key=env.get("BOT_KEY", ""),
            namespace=env.get("NAMESPACE", "dgw"),
            service=env.get("SERVICE", "dpy-echo"),
        ),
    )

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    await stop.wait()
    await attached.close()


if __name__ == "__main__":
    asyncio.run(main())
