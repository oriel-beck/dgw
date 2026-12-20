"""Async Python protocol core for dgw (v1)."""

from __future__ import annotations

import asyncio
import json
import secrets
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import aio_pika
import aiohttp

PROTOCOL_VERSION = 1


@dataclass
class Options:
    amqp_url: str
    service: str
    namespace: str = "dgw"
    instance_id: str = ""
    intents: list[str] = field(default_factory=list)
    events: list[str] = field(default_factory=list)
    partitions: int = 1
    token: str = ""  # with join_key: register with the Discord token on every connect
    join_key: str = ""
    bot_key: str = ""  # or register with the bot key, without the token
    connect_timeout: float = 20.0


@dataclass
class EventMeta:
    name: str
    message_id: str
    routing_key: str
    shard: str
    position: str
    received_ms: int = 0


@dataclass
class ReadyLine:
    t: str
    d: dict[str, Any]
    as_of: str = ""


class DgwError(Exception):
    def __init__(
        self,
        code: str,
        message: str = "",
        retry_after_ms: int = 0,
        supported_versions: list[int] | None = None,
    ) -> None:
        super().__init__(f"dgw: {code}: {message}" if message else f"dgw: {code}")
        self.code = code
        self.message = message
        self.retry_after_ms = retry_after_ms
        self.supported_versions = supported_versions or []


Handler = Callable[[dict[str, Any], EventMeta], Awaitable[None]]


class _DedupeSet:
    def __init__(self, limit: int = 10_000) -> None:
        self._limit = limit
        self._seen: OrderedDict[str, None] = OrderedDict()

    def seen(self, message_id: str) -> bool:
        if message_id in self._seen:
            return True
        if len(self._seen) >= self._limit:
            self._seen.popitem(last=False)
        self._seen[message_id] = None
        return False


def _with_credentials(raw_url: str, username: str, password: str, vhost: str) -> str:
    parts = urlsplit(raw_url)
    host = parts.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    port = f":{parts.port}" if parts.port else ""
    netloc = f"{quote(username, safe='')}:{quote(password, safe='')}@{host}{port}"
    path = "/" + quote(vhost, safe="")
    return urlunsplit((parts.scheme, netloc, path, parts.query, parts.fragment))


class Client:
    def __init__(self, opts: Options) -> None:
        self._opts = opts
        self._handlers: dict[str, list[Handler]] = {}
        self._on_error: Callable[[Exception], None] | None = None
        self._dedupe = _DedupeSet(10_000)

        self._ctrl_conn: aio_pika.abc.AbstractRobustConnection | None = None
        self._event_conn: aio_pika.abc.AbstractRobustConnection | None = None
        self._rpc_ch: aio_pika.abc.AbstractChannel | None = None
        self._rpc_wait: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._consumers: dict[str, tuple[aio_pika.abc.AbstractChannel, str]] = {}
        self._hb_task: asyncio.Task[None] | None = None
        self._http: aiohttp.ClientSession | None = None

        self._reply: dict[str, Any] = {}
        self.bot_key: str = opts.bot_key
        self.application_id: str = ""
        self.status: str = ""
        self.queues: list[str] = []
        self.rest_url: str = ""
        self.rest_secret: str = ""

    def on(self, event: str, handler: Handler) -> None:
        self._handlers.setdefault(event, []).append(handler)

    def on_error(self, handler: Callable[[Exception], None]) -> None:
        self._on_error = handler

    def _report_err(self, err: Exception) -> None:
        if self._on_error is not None:
            self._on_error(err)

    async def _start(self) -> None:
        if not self._opts.amqp_url:
            raise ValueError("amqp_url is required")
        if not self._opts.service:
            raise ValueError("service is required")
        if not self._opts.instance_id:
            self._opts.instance_id = secrets.token_hex(12)

        self._http = aiohttp.ClientSession()
        self._ctrl_conn = await aio_pika.connect_robust(
            self._opts.amqp_url,
            timeout=self._opts.connect_timeout,
            client_properties={"connection_name": f"dgw-py {self._opts.service}"},
        )
        self._rpc_ch = await self._ctrl_conn.channel()
        reply_q = await self._rpc_ch.get_queue("amq.rabbitmq.reply-to")
        await reply_q.consume(self._on_rpc_reply, no_ack=True)

        req: dict[str, Any] = {
            "v": PROTOCOL_VERSION,
            "type": "register",
            "service": self._opts.service,
            "instanceId": self._opts.instance_id,
            "intents": list(self._opts.intents),
            "partitions": max(1, self._opts.partitions),
        }
        if self._opts.events:
            req["events"] = list(self._opts.events)
        if self._opts.bot_key:
            req["bot"] = {"key": self._opts.bot_key}
        else:
            req["joinKey"] = self._opts.join_key
            req["bot"] = {"token": self._opts.token}

        rep = await self._rpc(req, timeout=self._opts.connect_timeout)
        if rep.get("status") == "rejected":
            await self._cleanup_conns()
            raise DgwError(
                rep.get("code", "UNKNOWN"),
                rep.get("message", ""),
                rep.get("retryAfterMs", 0),
                rep.get("supportedVersions", []),
            )

        self._reply = rep
        self.bot_key = rep.get("botKey") or self._opts.bot_key
        self.application_id = rep.get("applicationId", "")
        self.status = rep.get("status", "")
        self.queues = list(rep.get("queues") or [])
        self.rest_url = rep.get("restUrl", "")
        self.rest_secret = rep.get("restSecret", "")

        broker = rep.get("broker")
        if broker and broker.get("vhost"):
            bot_url = _with_credentials(
                self._opts.amqp_url,
                broker["username"],
                broker["password"],
                broker["vhost"],
            )
            self._event_conn = await aio_pika.connect_robust(
                bot_url,
                timeout=self._opts.connect_timeout,
                client_properties={"connection_name": f"dgw-py-events {self._opts.service}"},
            )
        else:
            self._event_conn = self._ctrl_conn

        await self._sync_consumers(self.queues, rep.get("interactionsQueue", ""))
        hb = rep.get("heartbeatSeconds") or 10
        self._hb_task = asyncio.create_task(self._heartbeat_loop(float(hb)))

    async def _on_rpc_reply(self, msg: aio_pika.abc.AbstractIncomingMessage) -> None:
        corr = msg.correlation_id
        if not corr:
            return
        fut = self._rpc_wait.pop(corr, None)
        if fut is not None and not fut.done():
            fut.set_result(json.loads(msg.body.decode("utf-8")))

    async def _rpc(self, req: dict[str, Any], timeout: float = 15.0) -> dict[str, Any]:
        assert self._rpc_ch is not None
        corr = secrets.token_hex(12)
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._rpc_wait[corr] = fut
        try:
            ex = await self._rpc_ch.get_exchange(f"{self._opts.namespace}.control", ensure=False)
            await ex.publish(
                aio_pika.Message(
                    body=json.dumps(req).encode("utf-8"),
                    content_type="application/json",
                    correlation_id=corr,
                    reply_to="amq.rabbitmq.reply-to",
                    type=req["type"],
                ),
                routing_key="request",
            )
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._rpc_wait.pop(corr, None)

    async def _heartbeat_loop(self, interval: float) -> None:
        try:
            while True:
                await asyncio.sleep(interval)
                try:
                    rep = await self._rpc(
                        {
                            "v": PROTOCOL_VERSION,
                            "type": "heartbeat",
                            "service": self._opts.service,
                            "instanceId": self._opts.instance_id,
                            "bot": {"key": self.bot_key},
                        },
                        timeout=10.0,
                    )
                    if rep.get("status") != "rejected":
                        self.queues = list(rep.get("queues") or [])
                        await self._sync_consumers(self.queues, rep.get("interactionsQueue", ""))
                except Exception as exc:
                    self._report_err(exc)
        except asyncio.CancelledError:
            return

    async def _sync_consumers(self, queues: list[str], interactions_queue: str) -> None:
        assert self._event_conn is not None
        want = set(queues)
        if interactions_queue:
            want.add(interactions_queue)

        for qname in list(self._consumers):
            if qname not in want:
                ch, _ = self._consumers.pop(qname)
                await ch.close()

        for qname in want:
            if qname in self._consumers:
                continue
            ch = await self._event_conn.channel()
            await ch.set_qos(prefetch_count=32)
            q = await ch.get_queue(qname, ensure=False)
            tag = await q.consume(self._on_event)
            self._consumers[qname] = (ch, tag)

    async def _on_event(self, msg: aio_pika.abc.AbstractIncomingMessage) -> None:
        mid = msg.message_id or ""
        if mid and self._dedupe.seen(mid):
            await msg.ack()
            return

        rk = msg.routing_key or ""
        name = rk.split(".", 1)[0] if "." in rk else rk
        headers = msg.headers or {}
        meta = EventMeta(
            name=name,
            message_id=mid,
            routing_key=rk,
            shard=str(headers.get("x-dgw-shard", "")),
            position=str(headers.get("x-dgw-pos", "")),
            received_ms=int(headers.get("x-dgw-received-ms", 0) or 0),
        )
        data = json.loads(msg.body.decode("utf-8"))
        hs = list(self._handlers.get(name, ())) + list(self._handlers.get("*", ()))
        try:
            for fn in hs:
                await fn(data, meta)
        except Exception as exc:
            self._report_err(exc)
            await msg.nack(requeue=False)
            return
        await msg.ack()

    async def set_presence(self, presence: dict[str, Any]) -> None:
        await self._send_command(3, presence)

    async def request_members(self, req: dict[str, Any]) -> None:
        await self._send_command(8, req)

    async def _send_command(self, op: int, data: dict[str, Any]) -> None:
        rep = await self._rpc(
            {
                "v": PROTOCOL_VERSION,
                "type": "command",
                "service": self._opts.service,
                "instanceId": self._opts.instance_id,
                "bot": {"key": self.bot_key},
                "op": op,
                "d": data,
            }
        )
        if rep.get("status") == "rejected":
            raise DgwError(rep.get("code", "UNKNOWN"), rep.get("message", ""), rep.get("retryAfterMs", 0))

    async def rest(self, method: str, path: str, json_body: Any = None) -> tuple[int, bytes]:
        assert self._http is not None
        url = self.rest_url.rstrip("/") + path
        headers = {"Authorization": f"Bot {self.rest_secret}"}
        async with self._http.request(method, url, json=json_body, headers=headers) as resp:
            return resp.status, await resp.read()

    async def ready(self, shard: int = 0, shards: int = 1) -> list[ReadyLine]:
        assert self._http is not None
        base = self.rest_url.removesuffix("/api/v10")
        url = f"{base}/dgw/v1/ready?shard={shard}&shards={shards}"
        headers = {"Authorization": f"Bot {self.rest_secret}"}
        async with self._http.get(url, headers=headers) as resp:
            text = await resp.text()
            if resp.status != 200:
                raise RuntimeError(f"dgw ready: HTTP {resp.status}: {text.strip()}")
            out: list[ReadyLine] = []
            for line in text.splitlines():
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                out.append(ReadyLine(t=obj["t"], d=obj["d"], as_of=obj.get("asOf", "")))
            return out

    async def close(self) -> None:
        if self._hb_task is not None:
            self._hb_task.cancel()
            try:
                await self._hb_task
            except asyncio.CancelledError:
                pass
            self._hb_task = None

        if self._ctrl_conn is not None and not self._ctrl_conn.is_closed:
            try:
                await self._rpc(
                    {
                        "v": PROTOCOL_VERSION,
                        "type": "unregister",
                        "service": self._opts.service,
                        "instanceId": self._opts.instance_id,
                        "bot": {"key": self.bot_key},
                    },
                    timeout=5.0,
                )
            except Exception:
                pass

        await self._cleanup_conns()

    async def _cleanup_conns(self) -> None:
        for _, (ch, _) in list(self._consumers.items()):
            try:
                await ch.close()
            except Exception:
                pass
        self._consumers.clear()
        if self._event_conn is not None and self._event_conn is not self._ctrl_conn:
            await self._event_conn.close()
            self._event_conn = None
        if self._ctrl_conn is not None:
            await self._ctrl_conn.close()
            self._ctrl_conn = None
        if self._http is not None:
            await self._http.close()
            self._http = None


async def connect(opts: Options) -> Client:
    c = Client(opts)
    await c._start()
    return c
