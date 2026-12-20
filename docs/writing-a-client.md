# Writing a dgw Client

`dgw` exposes a language-agnostic, versioned protocol over RabbitMQ and HTTP. The normative contract lives in [`spec/`](../spec/README.md); this guide walks through what a client implementation needs to do end to end.

## 1. Contract Files

Start from [`spec/`](../spec/README.md):

| File | What to implement against |
| --- | --- |
| `spec/amqp.json` | Exchanges, queues, routing keys, slot formula, and AMQP properties/headers |
| `spec/control/request.schema.json` | JSON Schema for `register`, `heartbeat`, `unregister`, `command`, `rotate_credentials`, `reshard` |
| `spec/control/reply.schema.json` | JSON Schema for control replies |
| `spec/status.schema.json` | JSON Schema for announcements on `{ns}.status` |
| `spec/errors.json` | All error codes, where they appear, and retryability |
| `spec/http.openapi.json` | REST proxy (`/api/v10/*`), guild state (`/dgw/v1/*`), and health endpoints |
| `spec/intents.json` | Gateway intents, bit positions, and events per scope |
| `spec/testdata/guild-state.json` | Conformance fixture for guild state merging |

Clients must ignore unknown JSON fields, AMQP headers, and status types so minor protocol additions remain backwards-compatible.

## 2. Connecting & Control RPC

1. **Connect to RabbitMQ** using the bootstrap URL (`dgw join-info`)—or the shared AMQP URL when `ISOLATION=prefix`.
2. **Passively declare `{ns}.control`** (default `dgw.control`). If it does not exist yet, `dgw` has not started: back off and retry.
3. **Open a direct reply-to RPC channel:**
   - Consume `amq.rabbitmq.reply-to` with `noAck: true`.
   - Publish control requests to exchange `{ns}.control` with routing key `request`, `reply_to: "amq.rabbitmq.reply-to"`, a unique `correlation_id`, `mandatory: true`, and `expiration` set to your request timeout (e.g. `10000` ms).
   - Match incoming replies on `amq.rabbitmq.reply-to` by `correlation_id`. Treat an unroutable (`basic.return`) message as `UNAVAILABLE` and a missing reply as `TIMEOUT`.

## 3. Registration & Credentials

Every control request includes `type`, `v: 1`, `service`, `instanceId` (unique per running process), and `bot`:

- **Token register:** send `bot: { token }` and `joinKey`. This works on every connect, including after the bot has already joined. The reply includes `botKey`; send that as `bot.key` on later requests of this process.
- **Bot-key register:** send `bot: { key: botKey }` so the instance needs neither the Discord token nor the join key.

On a `register` request, also send `intents` (names or bitfield) and optionally `events`, `mode` (`shared` or `broadcast`), `ordering` (`guild` or `none`), `partitions` (1–64), and `queue` (`messageTtlSeconds`, `maxBytes`).

Handle the reply's `status`:
- `active` — Start consuming `reply.queues` (and `reply.interactionsQueue` if set).
- `pending` — Start consuming now; `reply.missingIntents` will arrive once `dgw` turns them on.
- `approval_needed` — An operator must run `dgw intents approve`.
- `rejected` — Inspect `reply.code` (see `spec/errors.json`). Retry with backoff only on retryable codes (`UNAVAILABLE`, `JOIN_RATE_LIMITED`), honoring `reply.retryAfterMs` if present. `TIMEOUT` is not a code dgw sends: a client raises it itself when dgw does not answer in time, and may retry it.

**Per-bot broker login:** If the reply includes `broker` (`vhost`, `username`, `password`), open a second AMQP connection to the same host using those credentials and vhost for consuming event queues. Keep control RPC on the bootstrap connection. (With `ISOLATION=prefix`, `broker` is omitted and you reuse the control connection.)

## 4. Heartbeats, Partition Moves & Reconnection

- Send `heartbeat` every `reply.heartbeatSeconds` (default 15 s).
- Each heartbeat reply returns the current `queues` assigned to this instance. Reconcile your consumers:
  - Start consuming any newly listed queues.
  - Stop consuming any queues no longer listed (wait for in-flight handlers to finish, then cancel/close the channel so unacked messages return to the head of the queue).
- If a heartbeat returns `UNKNOWN_INSTANCE`, re-register.
- On any unexpected AMQP disconnect, tear down consumers and re-run the connect + `register` loop with exponential backoff and jitter.
- On graceful shutdown, drain running handlers, send `unregister` (so partitions move immediately), and close connections.

## 5. Consuming Events & Deduplication

- **Payload:** The AMQP message body is Discord's raw `d` JSON value, unchanged.
- **Metadata:**
  - `type` — Discord event name (e.g. `MESSAGE_CREATE`)
  - `message_id` — `<sessionId>:<seq>`, stable across Discord replays and RabbitMQ redeliveries
  - `x-dgw-v` — Protocol version (`1`)
  - `x-dgw-shard` — `<shardId>/<shardCount>`
  - `x-dgw-pos` — Monotonic position `<epoch>-<seq>`
  - `x-dgw-received-ms` — Unix timestamp (ms) when `dgw` received the event
- **Ordering:** For `ordering: "guild"` queues (not the interactions queue), process messages sequentially per queue so each guild's events stay in order.
- **At-least-once delivery:** Keep a bounded set (e.g. last 10,000) of seen `message_id`s and skip duplicates before running user handlers.
- **Acknowledgement:** Ack each message after handling it. Do not nack-requeue on application handler errors in `ordering: "guild"` mode, as that would block subsequent events for the same guild.

## 6. Guild State Cache (Optional)

`dgw` does not publish the initial `GUILD_CREATE` burst on session login. If your client maintains guild state:

1. Ensure `GUILDS` is in your requested intents (and if you filter `events`, include the `cachedEvents` listed in `spec/README.md`).
2. When assigned partition `p` of `n` (broadcast mode is `p=0, n=1`), start consuming the queue, then fetch `GET /dgw/v1/guilds?partition=p&partitions=n` (NDJSON, one guild snapshot per line).
3. Fetch that partition **once more** upon receiving its first AMQP delivery (with single-active-consumer, the previous owner may still have been draining messages during the first fetch).
4. Track the `x-dgw-pos` (`epoch-seq`) on every guild, channel, role, and active thread. Compare `(epoch, seq)` numerically and keep the higher position.
5. Keep deletion tombstones (e.g. 10 minutes) so an older snapshot cannot resurrect a deleted object. When applying a snapshot, delete any local object missing from the snapshot whose position is `<= guild.asOf`.
6. When a partition is unassigned, drop guilds belonging to it (`((guildId >> 22) % 64) % n == p`).

Validate your guild state implementation by replaying `spec/testdata/guild-state.json` and asserting the final state equals `want`.

## 7. Commands & REST Proxy

- **Gateway commands:** Send a `command` control request with `op: 3` (presence update) or `op: 8` (request guild members). For `op: 8`, the reply contains a `nonce`, and `GUILD_MEMBERS_CHUNK` messages arrive on your direct reply-to consumer with the same `correlation_id`.
- **REST proxy:** Send Discord API requests to `reply.restUrl` with `Authorization: Bot <reply.restSecret>` and `X-Dgw-Service: <service>`. Disable client-side 429 retries, as `dgw` enforces Discord's rate limits and retries 429s centrally. Responses generated locally by `dgw` carry `X-Dgw-Local: true`.
- **State HTTP base:** Replace `/api/vN` in `reply.restUrl` with `/dgw/v1` to reach `/dgw/v1/self`, `/dgw/v1/guilds`, `/dgw/v1/guilds/{id}`, and `/dgw/v1/ready`. A framework that starts from scratch can take its start-up state from `/dgw/v1/ready?shard=p&shards=n`: a READY and a GUILD_CREATE for each guild of the shard, one per line.

## 8. Conformance Checklist

Before publishing a client:
- Validate all outgoing control requests against `spec/control/request.schema.json`.
- Handle every `control` error code in `spec/errors.json`.
- Pass `spec/testdata/guild-state.json` if implementing guild state.
- Pass the conformance suite: add an adapter under [`test/conformance/`](../test/conformance/) that reads the scenario from the environment, like the four that exist, and run it with `go run ./test/conformance --client "<command>"`.
- Reference the cores in [`core/`](../core/) (TypeScript, Go, Python, Rust) as working examples.
