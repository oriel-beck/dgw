# dgw protocol, version 1

Everything a client needs to work with `dgw`, in any language. The
TypeScript client in `clients/typescript` implements it, but it is not the
contract: these files are.

| File | What |
| --- | --- |
| `amqp.json` | Exchanges, queues, routing keys, and the properties and headers of every message |
| `control/request.schema.json` | Control requests: `register`, `heartbeat`, `unregister`, `command` |
| `control/reply.schema.json` | Replies to control requests |
| `status.schema.json` | Announcements on the status exchange |
| `gateway.schema.json` | The WebSocket frames that replace RabbitMQ with `TRANSPORT=gateway` |
| `errors.json` | Every error code, where it appears and what to do |
| `http.openapi.json` | The REST proxy, the guild state endpoints and the health endpoints |
| `intents.json` | Gateway intents and the events each one delivers, per scope |
| `testdata/` | Conformance fixtures (`guild-state.json`: merging guild state) |

Schemas are JSON Schema 2020-12. Clients must ignore fields, headers and
status types they do not know: minor additions do not change `v`.

## A client's life

1. Connect to RabbitMQ. Passively declare the control exchange
   (`{ns}.control`); if it is missing, `dgw` has not started yet: retry.
2. Consume `amq.rabbitmq.reply-to` (direct reply-to, no ack) on a channel,
   and publish requests on that channel with `reply_to` set to it and a
   `correlation_id` of your own.
3. Send `register` with the intents and, optionally, events you need. The
   reply's `status` is `active`, `pending` (consume now; `missingIntents`
   follow once `dgw` has turned them on), `approval_needed` (an operator
   must approve) or `rejected` (see `code`).
4. Consume every queue in `queues`, and `interactionsQueue` if set.
   Acknowledge each message after handling it. Delivery is at least once:
   skip a `message_id` you have already handled.
5. Send `heartbeat` every `heartbeatSeconds`. Each reply lists the queues to
   consume now: start the new ones and stop the ones no longer listed
   (partitions move when instances come and go). On `UNKNOWN_INSTANCE`,
   register again. After any reconnect, register again.
6. On shutdown, send `unregister`, so your partitions move at once.

## Without RabbitMQ

With `TRANSPORT=gateway` dgw keeps the queues in its own memory, and
instances connect to dgw with one WebSocket, `GET /dgw/v1/gateway` on the
address the REST proxy listens on. Everything else in this file holds:
requests, replies, services, partitions, ordering and REST are the same.
The frames (`gateway.schema.json`) stand for the AMQP operations:

1. Connect and wait for `hello`. Answer every `ping` with `pong`.
2. Send control requests in `request` frames; `reply` carries the same `id`.
3. `consume` each queue a reply lists; `cancel` those no longer listed.
4. `ack` each `event` once it is handled. After a lost connection, events
   not acknowledged are delivered again (`redelivered`), first and in order.
5. After a reconnect, register and consume again.

One connection may register any number of bots: requests carry the bot, and
queue names are unique across bots. It can consume the queues of the bots
it registered and no others. Announcements (`status.schema.json`) about
those bots arrive as `status` frames.

Differences from RabbitMQ: dgw confirms an event to itself only once it is
acknowledged, so after a restart Discord replays what was not (with the
same `id`); a queue holds at most 32 MB, all queues together
`MEMORY_MAX_MB`, and beyond that the largest lose their oldest events;
there is no `broker` login in replies, and `rotate_credentials` replaces the
bot key only.

## Events

The body is Discord's `d`, unchanged. The AMQP `type` is the event name,
`x-dgw-shard` the shard, and `x-dgw-pos` the position (`epoch-seq`), which
grows per shard across sessions. With `ordering: guild`, one guild's events
reach one instance at a time, in order.

When dgw doubles the shard count, shard `p` of `N` hands its guilds to
shards `p` and `p+N` of `2N`, one shard at a time, so for a while shards of
both counts publish (`x-dgw-shard` `3/4` next to `5/8`). A guild's
positions keep growing across the move: new sessions start at a higher
epoch. Partitions and routing keys depend on the guild ID only, so queues
and bindings do not change.

A session's initial `GUILD_CREATE` burst is not published: it is state, not
news. Fetch it from `GET /dgw/v1/guilds` instead.

## Guild state

To keep guild state, receive the events in `cachedEvents` below, then:

1. Start consuming a partition, then fetch
   `GET /dgw/v1/guilds?partition=p&partitions=n` (fetch it again at the
   partition's first delivery: with a single active consumer, the previous
   owner may still have been consuming).
2. Every object, from an event or a fetch, carries a position. Keep the
   highest per object. Remember deletions for a while (the TypeScript
   client keeps them 10 minutes), so an older fetch cannot bring back a
   deleted object.
3. An object missing from a fetched guild whose position is at most the
   guild's `asOf` has been deleted.

`cachedEvents`, needing only GUILDS: `GUILD_CREATE`, `GUILD_UPDATE` (merge
it into the guild: it lacks GUILD_CREATE-only fields), `GUILD_DELETE`,
`CHANNEL_*`, `GUILD_ROLE_*`, `THREAD_CREATE`, `THREAD_UPDATE`,
`THREAD_DELETE`, `THREAD_LIST_SYNC`, `STAGE_INSTANCE_*`,
`CHANNEL_PINS_UPDATE`. Applied when received, if your intents bring them:
`GUILD_EMOJIS_UPDATE`, `GUILD_STICKERS_UPDATE`,
`GUILD_SCHEDULED_EVENT_*`, `GUILD_SOUNDBOARD_SOUND_*`,
`GUILD_SOUNDBOARD_SOUNDS_UPDATE`, `GUILD_MEMBER_ADD`/`REMOVE`
(`member_count`). `testdata/guild-state.json` checks the result.

## Commands

`command` with `op` 3 (presence, every shard, kept for later logins) or 8
(request guild members). For opcode 8 the reply has a `nonce`, and
`GUILD_MEMBERS_CHUNK` messages follow on your reply queue with your
`correlation_id`; they are never published to other instances.

## REST

Point your REST client at the reply's `restUrl` and send
`Authorization: Bot <restSecret>`. `dgw` adds the bot token and keeps to
Discord's rate limits; responses it answers itself carry
`X-Dgw-Local: true`.

In a cluster, the `rest` processes also answer token checks from `control`:
`GET /api/v10/applications/@me` with a joining bot's token as
`Authorization: Bot <token>` and `X-Dgw-Token-Check` set to the base64url
(no padding) HMAC-SHA256 of the token, label `token-check`, under a key
derived from `TOKEN_KEY`. They pass Discord's response through, or answer
403 (local) for a wrong proof. Clients never send this header.

## Versions

Every request carries `v`. `dgw` accepts the current major version and the
previous one, and rejects others with `UNSUPPORTED_VERSION`, listing
`supportedVersions`.
