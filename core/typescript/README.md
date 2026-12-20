# @dgw/client

The TypeScript protocol core for [`dgw`](../../README.md), a self-hosted Discord gateway that publishes events to RabbitMQ and proxies Discord REST calls. It does what every core in [`core/`](../) does: register, heartbeat, consume the assigned queues (following partition moves), skip duplicates, send gateway commands, and reach the REST proxy and the ready stream. Caches, REST helpers and framework integration belong in a wrapper on top, like [`wrappers/discordjs`](../../wrappers/discordjs/).

- **Runtime:** Node.js >= 22.18 (ES modules)
- **Dependencies:** `amqplib`, `discord-api-types` (types only)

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
    await bot.rest('POST', `/channels/${message.channel_id}/messages`, { content: 'pong' });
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
| `dedupeSize` | `10000` | Number of recent `message_id`s remembered to skip duplicates (`0` disables). |
| `requestTimeoutMs` | `10000` | Timeout per control request (ms). |
| `connectTimeoutMs` | `60000` | Maximum time `start()` retries on transient errors (ms). |
| `logger` | no-op | `{ info(msg, fields?), warn(msg, fields?) }`. |

## `Bot` API

| Member | Description |
| --- | --- |
| `on(event, handler)` | Registers an event handler. Typed via `DispatchData` from `discord-api-types`; `'*'` receives every event. Handlers for a single event run sequentially, and the message is acked after the last handler finishes. |
| `onError(handler)` | Receives handler errors and connection issues (defaults to `console.error`). |
| `rest(method, path, body?, init?)` | `fetch` through `dgw`'s REST proxy with `Authorization: Bot <restSecret>` and `X-Dgw-Service`. Objects are sent as JSON; strings, `FormData` and `Blob` as is. Returns the `Response`; the proxy retries 429s itself. |
| `ready(shard = 0, shards = 1)` | Fetches `GET /dgw/v1/ready` and returns its lines (`{ t, d, asOf? }`): `READY`, then one `GUILD_CREATE` per guild, to fill a framework's caches at start-up. |
| `setPresence(presence)` | Sends Gateway opcode 3 (presence update) across all shards. |
| `requestMembers(data)` | Sends Gateway opcode 8 and returns the nonce `dgw` gave it. `dgw` sends the `GUILD_MEMBERS_CHUNK` replies to this instance only; the core does not collect them. |
| `close({ removeService?, removeBot? })` | Drains running handlers, sends `unregister`, and closes connections. |
| `restUrl`, `restSecret` | The REST proxy base URL (ending in `/api/v10`) and secret, for other HTTP clients. |
| `queues`, `status`, `lastReply`, `botKey`, `applicationId`, `service`, `instanceId` | Read-only state accessors. |

Rotating credentials, resharding and the guild-state endpoints (`GET /dgw/v1/guilds`, `/self`) are part of the protocol in [`spec/`](../../spec/README.md) but not of the core.

### Error Handling (`DgwError`)

Control errors throw `DgwError` with:
- `code`: a `RejectCode`, `'TIMEOUT'`, or `'NOT_REGISTERED'`
- `reply`: the raw control reply, if any
- `retryable`: `true` for `UNAVAILABLE`, `TIMEOUT`, and `JOIN_RATE_LIMITED`

## Development

```sh
npm ci
npm run typecheck   # also checks examples/echo and the adapters in test/
npm test
npm run build
```

The conformance adapter is [`test/conformance/typescript`](../../test/conformance/typescript/conformance.mts); the e2e fixtures are in [`test/e2e/fixtures`](../../test/e2e/fixtures/).
