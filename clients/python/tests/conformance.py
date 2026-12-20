"""Conformance adapter for dgw-client (Python), driven by cmd/dgw-conformance."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from pathlib import Path

import aiohttp

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dgw import DgwError, Options, connect


async def main() -> None:
    env = os.environ
    scenario = env.get("DGW_SCENARIO", "listen")
    label = env.get("LABEL", "conf")
    intents = [s for s in env.get("INTENTS", "").split(",") if s]

    opts = Options(
        amqp_url=env.get("AMQP_URL", ""),
        namespace=env.get("NAMESPACE", "dgw"),
        service=env.get("SERVICE", "conf"),
        intents=intents,
        partitions=int(env.get("PARTITIONS", "1")),
        token=env.get("BOT_TOKEN", ""),
        join_key=env.get("JOIN_KEY", ""),
        bot_key=env.get("BOT_KEY", ""),
        connect_timeout=20.0,
    )

    if scenario == "join-expect-error":
        try:
            bot = await connect(opts)
            await bot.close()
            print("expected rejection, but connected", file=sys.stderr)
            sys.exit(1)
        except DgwError as err:
            print(f"rejected {err.code}", flush=True)
            sys.exit(0)

    bot = await connect(opts)

    if scenario == "commands":
        await bot.set_presence({"status": "online", "activities": [], "since": None, "afk": False})
        await bot.close()
        return

    if scenario == "rest-ratelimit":
        async def one(i: int) -> None:
            status, body = await bot.rest("POST", "/channels/12345/messages", {"content": f"burst-{i}"})
            if status // 100 != 2:
                raise RuntimeError(f"HTTP {status}: {body!r}")

        await asyncio.gather(*(one(i) for i in range(8)))
        await bot.close()
        return

    sink_url = env.get("SINK_URL", "")
    session = aiohttp.ClientSession()

    async def on_event(data: dict, meta) -> None:
        async with session.post(
            sink_url,
            json={
                "instance": label,
                "service": opts.service,
                "name": meta.name,
                "messageId": meta.message_id,
                "shard": meta.shard,
                "pos": meta.position,
                "data": data,
            },
        ) as resp:
            await resp.read()

    bot.on("*", on_event)
    bot.on_error(lambda err: print(f"{label}: {err}", file=sys.stderr, flush=True))

    print(f"ready {json.dumps(bot.queues)} {bot.status}", flush=True)
    if env.get("PRINT_BOT_KEY"):
        print(f"botkey {bot.bot_key}", flush=True)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    await stop.wait()
    await bot.close()
    await session.close()


if __name__ == "__main__":
    asyncio.run(main())
