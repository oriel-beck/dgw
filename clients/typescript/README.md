# @dgw/client

TypeScript client for [`dgw`](../../README.md), a self-hosted Discord gateway that publishes events to RabbitMQ and proxies Discord REST calls.

- **Runtime:** Node.js >= 22.18 (ES modules)
- **Dependencies:** `amqplib`, `@discordjs/rest`, `discord-api-types`

## Quick Start

```ts
import { connect } from '@dgw/client';

const bot = await connect({
  amqpUrl: process.env.AMQP_URL!,
  botKey: process.env.DGW_BOT_KEY!,
  service: 'my-bot',
  intents: ['GUILDS', 'GUILD_MESSAGES', 'MESSAGE_CONTENT'],
  events: ['MESSAGE_CREATE'],
});

bot.on('MESSAGE_CREATE', async (message) => {
  if (message.content === '!ping') {
    await bot.rest.post(`/channels/${message.channel_id}/messages`, {
      body: { content: 'pong' },
    });
  }
});

bot.onError((err) => console.error('dgw:', err.message));
```

On a bot's **first run** (before `dgw` has stored its token), pass `token` and `joinKey` instead of `botKey`. `dgw` seals the token, starts the bot's shards, and returns a `botKey` in `bot.botKey` (also printable with `dgw bot-key`). Use `botKey` for all subsequent runs.

See [`examples/echo/echo.ts`](../../examples/echo/echo.ts) for a complete runnable bot.

## `connect(options)`

Creates a `Bot`, awaits `bot.start()`, and returns it. Event deliveries are held behind a gate that opens on the next macrotask after `connect()` resolves, so `bot.on(...)` handlers registered immediately after `await connect(...)` receive every event.

| Option | Default | Description |
| --- | --- | --- |
| `amqpUrl` | *(required)* | Bootstrap URL (`dgw join-info`), or the operator's AMQP URL with `ISOLATION=prefix`. |
| `botKey` | — | Bot key from a previous register reply or `dgw bot-key`. |
| `token` + `joinKey` | — | Discord bot token and operator join key (first instance only, or after a token reset). |
| `service` | *(required)* | Service name owning the queues and intent set. |
| `intents` | *(required)* | Array of intent names or a bitfield. |
| `events` | all allowed | Restrict delivery to specific event names. |
| `mode` | `'shared'` | `'shared'` (instances split events) or `'broadcast'` (every instance gets every event). |
| `ordering` | `'guild'` | `'guild'` (per-guild ordering) or `'none'`. |
| `partitions` | `1` | Number of event queues (`1` to `64`). |
| `queue` | — | `QueueOptions`: `{ messageTtlSeconds?, maxBytes? }`. |
| `namespace` | `'dgw'` | `dgw`'s `NAMESPACE`. |
| `instanceId` | random UUID | Unique identifier for this instance. |
| `prefetch` | `32` | Unacknowledged messages per queue. |
| `dedupeSize` | `10000` | Number of recent `message_id`s remembered by `RecentIds` (`0` disables). |
| `requestTimeoutMs` | `10000` | Timeout per control request (ms). |
| `connectTimeoutMs` | `60000` | Maximum time `start()` retries on transient errors (ms). |
| `cache` | `false` | Maintain local guild state in `bot.guilds` (cannot combine with `mode: 'shared'` + `ordering: 'none'`). |
| `logger` | no-op | `{ info(msg, fields?), warn(msg, fields?) }`. |

## `Bot` API

| Member | Description |
| --- | --- |
| `on(event, handler)` | Registers an event handler. Typed via `DispatchData` from `discord-api-types`; `'*'` receives every event. Handlers for a single event run sequentially, and the message is acked after the last handler finishes. |
| `onError(handler)` | Receives handler errors and connection issues (defaults to `console.error`). |
| `rest` | Cached `@discordjs/rest` `REST` client pointed at `dgw`'s proxy (60 s timeout, `retries: 0` since `dgw` retries 429s). |
| `restTarget` | `{ url, token, headers }` for custom HTTP clients (`headers` includes `X-Dgw-Service`). |
| `fetchGuild(id)` | Fetches `GET /dgw/v1/guilds/{id}` and merges it into `bot.guilds` (`undefined` on `UNKNOWN_GUILD`). |
| `self()` | Fetches `GET /dgw/v1/self` (bot user and application info). |
| `syncGuilds()` | Waits for any in-flight partition state fetches to finish. |
| `setPresence(presence)` | Sends Gateway opcode 3 (presence update) across all shards. |
| `requestMembers(guildId, opts)` | Sends Gateway opcode 8 and collects `GUILD_MEMBERS_CHUNK` replies into `{ members, notFound, presences }`. |
| `reshard()` | Requests a shard doubling; returns `{ from, to, doubling }`. |
| `rotateCredentials()` | Rotates the bot key and RabbitMQ login (requires `joinKey`) and moves consumers to the new connection. |
| `close({ removeService?, removeBot? })` | Drains running handlers, sends `unregister`, and closes connections. |
| `guilds`, `queues`, `status`, `lastReply`, `botKey`, `service`, `instanceId` | Read-only state accessors. |

### Error Handling (`DgwError`)

Control and REST errors throw `DgwError` with:
- `code`: a `RejectCode`, `'TIMEOUT'`, or `'NOT_REGISTERED'`
- `reply`: the raw control reply, if any
- `retryable`: `true` for `UNAVAILABLE`, `TIMEOUT`, and `JOIN_RATE_LIMITED`

### Guild State (`cache: true` / `GuildState`)

When `cache: true`:
- `GUILDS` is automatically added to `intents` (and `STATE_EVENTS` to `events` if `events` is specified).
- On partition assignment, the client fetches `GET /dgw/v1/guilds?partition=p&partitions=n` (NDJSON) and refetches once on the partition's first delivery to close any single-active-consumer handover race.
- Every object tracks its `x-dgw-pos` (`epoch-seq`) position; newer positions win, and deletions keep 10-minute tombstones so older snapshots cannot resurrect deleted objects.
- `GuildState`, `STATE_EVENTS`, `EXTRA_STATE_EVENTS`, `comparePositions`, and `guildPartition` are also exported for standalone use.

## Development

```sh
npm ci
npm run typecheck
npm test
npm run build
```
