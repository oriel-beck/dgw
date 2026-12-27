# Discord gateway over RabbitMQ: build plan

2026-12-17 · Oriel Beck

Build an open-source, self-hosted service in Go that sits between Discord and a bot. It holds the Gateway sessions, publishes events to RabbitMQ and proxies REST calls within Discord’s rate limits. Bot instances register the intents they need at runtime. The same program must suit a bot in one server and a bot in millions.

## Scope

One deployment can serve many bots at once, each with its own shards. Bots join by registering and leave when their last instance is gone. No operator adds or removes them.

**In scope**

- Any intents, including privileged ones the app is approved for.
- Registering, changing and removing intents without restarting the gateway.
- Bots that can restart or redeploy without losing events.
- Sessions that resume after a gateway restart, crash or move to another machine.
- Growing from one shard to thousands without a gap in events.
- One REST proxy that enforces the bot’s limits across all instances and shards.
- Bots in any language, through a documented, versioned protocol. The first client library is TypeScript, and framework wrappers come in later releases.

**Out of scope for 1.0**

- Voice connections.
- Billing, usage quotas or public sign-up pages for a hosted service.
- Caching members, presences or messages.
- Calls made with OAuth2 user tokens.
- Isolation between services. Anyone with broker access is trusted as if they held the bot token.

## Two ways to run it

There is one program, `dgw`, with three roles. A small bot runs all of them in one process. A large bot runs them separately.

|  | Standalone | Cluster |
| --- | --- | --- |
| Command | `dgw all` | `dgw control`, `dgw gateway`, `dgw rest` |
| Suits | One server up to a few hundred thousand, depending on traffic | Larger bots, or anyone who needs failover |
| Needs | RabbitMQ | RabbitMQ, PostgreSQL, and Redis or Valkey |
| Saved state | SQLite file | PostgreSQL |
| If one process dies | Short gap, then resume | Another process takes over |

| Role | Job | Copies in a cluster |
| --- | --- | --- |
| `control` | Registrations, intents, shard assignment, login permits | 2: one active, one standby |
| `gateway` | Discord sessions and publishing | As many as the shards need |
| `rest` | REST proxy | 2: one active, one standby |

Both modes use the same code behind one `Store` interface. Standalone is the default and must start with only a join key hash, a token encryption key and a RabbitMQ address.

**Without RabbitMQ**

`TRANSPORT` chooses how events reach instances. It is a mode of `dgw all` and of the client packages, for bots that do not want to run a broker, and for services that host many small bots.

|  | `rabbitmq` (default) | `gateway` |
| --- | --- | --- |
| Queues | In RabbitMQ | In dgw’s memory, with the same rules |
| Instances connect to | RabbitMQ | dgw: one WebSocket, `GET /dgw/v1/gateway`, for any number of bots |
| An event is confirmed when | RabbitMQ stored it | Every queue is done with it: handled, expired or dropped |
| dgw restarts | Events wait in RabbitMQ | Discord replays what was not handled, while the session lasts |
| Limits | RabbitMQ’s | 32 MB per queue and `MEMORY_MAX_MB` (256) in all; the largest backlogs lose their oldest events first |
| Cluster | Yes | No |

The control messages, services, partitions, ordering and REST proxy are the same, so an instance changes only its address. `COMPRESSION=off` drops Discord’s compression, which about halves the memory of small bots.

**Terms**

| Term | Meaning |
| --- | --- |
| Service | A named group of bot instances, such as `moderation`. It owns queues and a set of intents. |
| Instance | One running process of a service. |
| Worker | One running `gateway` process. |
| Desired intents | The intents of every registered service, plus `GUILDS` when the cache is on. |
| Active intents | The intents a shard’s current session logged in with, stored per shard. |

## Stack and layout

Use the current stable Go release and pin every dependency in `go.mod`. Keep dependencies few.

| Need | Package |
| --- | --- |
| WebSocket | `github.com/coder/websocket` |
| Discord’s zstd stream | `github.com/klauspost/compress/zstd` |
| RabbitMQ | `github.com/rabbitmq/amqp091-go` (reconnecting is our job) |
| PostgreSQL | `github.com/jackc/pgx/v5` |
| SQLite, without cgo | `modernc.org/sqlite` |
| Metrics | `github.com/prometheus/client_golang` |
| Logs, HTTP | Go standard library |
| Integration tests | `github.com/testcontainers/testcontainers-go` |

The cluster cache uses `github.com/valkey-io/valkey-go`, which works with both Redis and Valkey.

```
cmd/dgw/            the program and its admin commands
internal/
  session/          one Discord session: login, heartbeat, resume
  shard/            handover, event comparison, confirmed sequence
  control/          registrations, intents, assignment, login permits
  broker/           RabbitMQ topology, publisher, control requests
  rest/             REST proxy and rate limits
  store/            Store interface, SQLite, PostgreSQL
  cache/            guild state: memory with SQLite snapshot, Redis
spec/               JSON Schemas and intent-to-event map
clients/typescript/ first client library
test/fakediscord/   fake Gateway and REST server
test/load/          load generator
deploy/             compose files and Kubernetes manifests
```

**Why a custom session client**

General Go libraries decode every event into structs and mark it as received before it reaches RabbitMQ. This service needs the raw payload and must control which sequence number it resumes from.

- Read only `op`, `s`, `t` and the routing IDs from each payload. Forward the rest as raw bytes.
- Fully decode an event only when the cache or a handover needs it.
- Unknown event names must pass through, so new Discord events work without a release.
- Never block heartbeats on parsing, RabbitMQ or the database.

[disgo](https://github.com/disgoorg/disgo) and [Spectacles](https://github.com/spec-tacles/gateway) are good references for protocol details. Check each licence before copying any code.

## RabbitMQ contract

The service owns every exchange, queue and binding. Instances only consume their queues and send control requests. All names start with a configurable namespace, `dgw` by default. Support RabbitMQ 4.

| Exchange | Type | Carries |
| --- | --- | --- |
| `dgw.events` | topic, durable | Discord events |
| `dgw.control` | direct, durable | Requests from instances |
| `dgw.status` | topic, durable | `intents.active`, `intents.blocked`, `intents.approval_needed`, `events.gap`, `shards.changed` |

**Routing key:** `{EVENT}.{scope}.{slot}.{id}`

- `scope` is `guild`, `dm` or `global`. It keeps direct messages away from a service that only asked for `GUILD_MESSAGES`.
- `id` is the guild ID, the channel ID for direct messages, or `0` for global events. `GUILD_CREATE`, `GUILD_UPDATE` and `GUILD_DELETE` use the guild’s own ID.
- `slot` is `(id >> 22) % 64`. It lets a service split its traffic over several queues while each guild stays in one queue.

**Queues**

| Queue | Use |
| --- | --- |
| `dgw.q.<service>.<n>` | Events, split into 1 to 64 partitions. The default is 1. |
| `dgw.q.<service>.interactions` | Interactions only, so they never wait behind other events. |
| `dgw.q.<service>.i.<instanceId>` | Broadcast mode: every instance gets every event. Expires after 5 unused minutes. |

- With one partition, binding by event name is enough. With more, bind each partition to its share of the 64 slots.
- `ordering: "guild"` keeps each guild’s events in order. Each partition then has one active consumer, and `control` spreads partitions across instances. Set `x-single-active-consumer` as a safeguard.
- `ordering: "none"` lets every instance consume every partition.
- Queues are durable and messages persistent. Operators choose classic queues (default) or quorum queues for a replicated broker.
- Default limits per queue are a 10-minute TTL and 1 GB, dropping the oldest. Both can be changed per service.
- Interactions expire after 2.5 seconds, because Discord requires a first response within 3 seconds.
- If a service asks for different queue settings, reject it with `QUEUE_CONFIG_CONFLICT`. Never delete a queue that may hold events.

**Skip events nobody wants**

`control` sends each worker the set of event names and scopes in use. Workers drop everything else before publishing. This matters most for presence and typing events on large bots.

**Message**

The body is Discord’s `d` value, byte for byte. Everything else travels in AMQP properties, so workers never rebuild the JSON.

| Property | Value |
| --- | --- |
| `message_id` | `<sessionId>:<seq>`, unchanged when Discord replays an event |
| `type` | Event name |
| `timestamp` | When the worker received it |
| `x-dgw-v` | Protocol version, `1` |
| `x-dgw-shard` | `<shard id>/<shard count>` |
| `x-dgw-pos` | `<epoch>-<n>`. Later events for a guild always have a higher position, also after a shard moves. |
| `x-dgw-received-ms` | When the worker received it, in Unix milliseconds. `timestamp` holds whole seconds only, AMQP’s limit. |

Delivery is at least once, so instances must tolerate duplicates.

`x-dgw-received-ms` is the moment the worker read the event from Discord’s connection. Use it for:

- **Latency.** An instance subtracts it from its own clock when it handles the event, and gets the time the event spent in `dgw`, RabbitMQ and its own queue. A gap that keeps growing means the consumers fall behind. The load tests measure the 50 ms target with it.
- **Timing within a second,** in logs and traces, where `timestamp` cannot tell events apart.

It is not part of the event’s identity. A replayed event keeps its `message_id` but carries a new receive time, so deduplicate by `message_id` and order by `x-dgw-pos`, never by this header. Small values are only as accurate as the clocks of the worker and the instance, so keep both synced (NTP).

## Registration protocol

An instance sends a request to `dgw.control`, gets a reply, then consumes the queues named in it.

```json
{
  "type": "register",
  "v": 1,
  "service": "moderation",
  "instanceId": "a uuid created at process start",
  "intents": ["GUILD_MESSAGES", "MESSAGE_CONTENT"],
  "events": ["MESSAGE_CREATE", "MESSAGE_DELETE"],
  "mode": "shared",
  "ordering": "guild",
  "partitions": 1
}
```

- `intents` is required, as names or a bitfield. It drives the Discord sessions.
- `events` is optional and narrows delivery. Left out, the service gets every event its intents allow.
- Unknown intent bits are accepted as a number if the operator allows them, so new intents work without a release.

```json
{
  "status": "active",
  "queues": ["dgw.q.moderation.0"],
  "missingIntents": [],
  "shardsReady": "1/1",
  "heartbeatSeconds": 15,
  "gatewayLatencyMs": [38],
  "restUrl": "http://dgw:8080/api"
}
```

| Status | Meaning |
| --- | --- |
| `active` | Every shard already has the requested intents. |
| `pending` | Queues are bound. Events for `missingIntents` start shard by shard as they log in again. |
| `approval_needed` | As `pending`, but an operator must approve the change first. |
| `rejected` | Nothing changed. The reply has a code: `INTENT_NOT_ALLOWED`, `EVENT_NOT_COVERED`, `QUEUE_CONFIG_CONFLICT` or `BAD_REQUEST`. |

**Lifetime**

- Instances send a `heartbeat` every 15 seconds and are removed after 60 seconds of silence. The heartbeat reply lists the partitions the instance should consume.
- A service outlives its instances. Its queues and intents stay for 24 hours (`SERVICE_TTL`), so a redeploy changes nothing on Discord’s side.
- While several instances are live, the service uses the union of their intents and events. Instances must acknowledge and ignore events they don’t recognise.
- `unregister` removes one instance. With `"removeService": true` it also removes the service.
- Registrations are saved, so restarting the service needs no re-registration.
- If `control` is down, events keep flowing. Only new registrations and changes wait.

## Bots joining and leaving

A bot exists in `dgw` only while it has registered instances. The first registration for an unknown application starts its sessions, and its last instance leaving stops them. Operators set the join policy once and never manage individual bots.

**Joining**

1. An instance connects with the bootstrap user to the bootstrap vhost, `dgw-bootstrap`, which holds only the `dgw.control` exchange.
2. Its `register` request adds `"bot": {"token": "..."}` and the join key, `"joinKey": "..."`.
3. `dgw` checks the token with `GET /applications/@me`. That gives the application ID and its approved privileged intents. An invalid token is rejected with `BOT_TOKEN_INVALID`.
4. For a new application, `dgw` creates the bot’s vhost and RabbitMQ user, saves the token encrypted, reads `GET /gateway/bot` and starts the shards within that bot’s login limits.
5. The reply adds the vhost, RabbitMQ username and password, and a REST proxy secret for this bot. The instance reconnects to its vhost and consumes from there.
6. Later instances of the same application join the existing bot. They still send the token, which proves they own it.

**Who may join**

`dgw` runs any bot whose instance sends the correct join key and a token Discord accepts. Nothing else is checked: there is no allowlist and no operator approval. The operator sets `JOIN_KEY_HASH`, an Argon2id hash of the key. Instances send the key itself, and `dgw` verifies it against the hash.

- There is no default key and no open mode. `dgw` refuses to start without `JOIN_KEY_HASH`.
- `dgw keygen` creates a random 32-byte key, shows it once, and prints the hash to put in the config. A key of your own must be at least 32 characters, or `dgw` refuses to start.
- The server stores only the hash, never the key. Use `golang.org/x/crypto/argon2`.
- The key travels only over `amqps://` or a broker marked private, like tokens. It never appears in logs, metrics or replies.
- Allow 5 failed join attempts per minute per connection, then refuse for a minute. Log each failure without the key.
- `JOIN_KEY_HASH` takes a comma-separated list, so a new key can be added before the old one is removed.
- `TOKEN_KEY`, which encrypts stored bot tokens, has no default either. `dgw` refuses to start without it.

**Leaving**

- A bot leaves when it has had no live instances for `BOT_TTL`, 24 hours by default. A redeploy inside that window costs no logins.
- `unregister` with `"removeBot": true` makes it leave at once.
- Leaving closes its sessions with code 1000, then deletes its token, sessions, cache, services, queues, vhost and RabbitMQ user.
- If Discord rejects the token (401, or close code 4004), the bot stops at once. Heartbeat replies return `BOT_TOKEN_INVALID`, and it leaves after `BOT_TTL` unless an instance registers with a working token.
- A registration with a new token for the same application replaces the stored one. New connections use it; Discord ends the old sessions itself if the token was reset.

**Isolation between bots**

- Each bot has its own vhost and RabbitMQ user, so one bot’s instances cannot read another’s events or send its commands. This needs RabbitMQ management access, given in `RABBITMQ_ADMIN_URL`.
- Without admin access, `ISOLATION=prefix` puts bots in one vhost with a name prefix each. Anyone with broker access can then read every bot. Say so in the docs.
- Tokens travel only over `amqps://` or a broker address the operator marks private. Otherwise registration is refused, unless `ALLOW_PLAINTEXT_TOKENS=true` for local development.
- Tokens are encrypted at rest with `TOKEN_KEY`. They never appear in logs, metrics, replies or status messages.
- Every limit is per bot: REST buckets and global limit, invalid requests, daily logins, `max_concurrency`, intent policy and approvals. One bot running out never affects another.
- Capacity is the only other reason a bot waits. When the workers have no room for its shards, the reply is `pending` with `NO_CAPACITY`, and the bot starts as soon as room appears. The optional `MAX_SHARDS_PER_BOT` stops one bot from filling every worker.
- Workers carry shards from many bots. `control` spreads each bot’s shards over several workers, so losing one worker never takes a whole bot down.

**RabbitMQ setup per bot**

`dgw` creates everything through the RabbitMQ management API, using the admin account in `RABBITMQ_ADMIN_URL`. The operator never creates vhosts or users by hand.

| Item | Created when | Details |
| --- | --- | --- |
| Bootstrap vhost `dgw-bootstrap` and user `dgw-bootstrap` | `dgw` starts | Holds only `dgw.control`. The user may publish there and use direct reply-to, and nothing else. Its password is `BOOTSTRAP_PASSWORD`, given to bot operators with the join key. |
| Bot vhost `dgw-<applicationId>` | The bot’s first join | Holds the bot’s exchanges and queues. `dgw`’s own user has full rights. |
| Bot user `dgw-<applicationId>` | The bot’s first join | A random 32-byte password. Permissions on the bot vhost: configure `^$`, write `^$`, read `^dgw\.q\..*`. No rights anywhere else. |

- The join reply carries the vhost, username and password. It goes through direct reply-to, so only the asking connection sees it. Later instances of the same bot get the same login after the same key and token checks.
- The bot’s password is stored encrypted with `TOKEN_KEY`, never in plain text.
- An instance can send `rotate_credentials` with the bot’s token. `dgw` sets a new password and returns it; the old one stops working after 10 minutes, so other instances can switch. Use this after a leak.
- Commands and registrations still go to `dgw.control` in the bootstrap vhost, so each instance keeps two connections: bootstrap for control, its own vhost for events.
- When the bot leaves, `dgw` deletes the bot user, then the vhost, which removes its queues.
- Creating these must be repeatable: if `dgw` crashes halfway, the next join finishes the job instead of failing.

**RabbitMQ limits per bot**

Set when the vhost and user are created, from operator defaults:

| Setting | Default | Applied as |
| --- | --- | --- |
| `BOT_MAX_CONNECTIONS` | 100 | Vhost and user connection limits |
| `BOT_MAX_CHANNELS` | 500 | User channel limit |
| `BOT_MAX_QUEUES` | 200 | Vhost queue limit |
| Queue TTL and size | 10 minutes, 1 GB | A policy on the bot vhost |

Discord’s limits are separate. `dgw` tracks those itself per application ID, as described above.

## Intent rules

A shard logs in again only when the desired intents include something its session lacks. If nothing new is needed, the session stays open or resumes.

| Situation | Action |
| --- | --- |
| Running, desired intents already active | Update bindings only. Discord is not contacted. |
| Running, an intent is missing | Wait 5 seconds for other changes (15 at most), check the policy, then hand over shard by shard. |
| Running, an intent is no longer wanted | Keep it. Drop it the next time the shard logs in. |
| Connection lost | Resume. |
| Process restarted, saved intents cover the desired ones | Resume. |
| Process restarted, saved intents lack one | Resume first, then hand over. This avoids a gap. |
| Discord rejects the resume | Log in with the desired intents and announce `events.gap`. |

The check is `desired &^ active == 0`. Resume cannot carry intents, so a saved session must store the intents it logged in with.

**Cost and approval**

Every change costs one login per shard. Discord allows 1,000 logins a day, or `max(2000, servers / 1000 * 5)` for bots above 150,000 servers. Going over ends every session and resets the bot token.

| `INTENT_POLICY` | Behaviour |
| --- | --- |
| `auto` (default) | Apply changes costing up to 5% of the daily total. Ask for approval above that. |
| `approve` | Always ask. |
| `locked` | Reject any intent that is not already active. |

- Operators approve with `dgw intents approve`, which shows the cost and expected duration first.
- Read the real `total`, `remaining` and `max_concurrency` from `GET /gateway/bot`. Never hard-code them.
- Always keep enough logins for one full start of every shard, or 20% of the daily total if that is higher.
- `control` hands out login permits: one per 5 seconds for each `shard_id % max_concurrency`. No worker logs in without one.

**Checking before asking Discord**

- `ALLOWED_INTENTS` defaults to every normal intent plus the privileged ones enabled on the app, read from the flags in `GET /applications/@me`.
- Change one shard first. If it closes with 4013 or 4014, keep its old session, block the new intents, announce `intents.blocked` and stop.

**Known limit:** `MESSAGE_CONTENT` changes fields inside events, not which events arrive. Once one service activates it, every service receiving messages sees the content.

## Sessions, shards and recovery

### Handover: changing intents without a gap

Discord allows several sessions with the same shard ID and count, so a worker opens the new session before closing the old one. Each shard does this on its own, in batches limited by login permits and memory.

1. Open a second session for the shard with the desired intents.
2. Keep publishing from the old session. Remember fingerprints of what it published in the last 20 seconds.
3. Wait until the new session is ready and its first `GUILD_CREATE` burst is over, or 15 seconds after `READY`. Feed that burst to the cache and don’t publish it.
4. Buffer only the last 10 seconds of other events from the new session.
5. In one step, stop publishing from the old session and start from the new one.
6. Publish buffered events the old session had not published. Keep comparing for another 10 seconds.
7. Save the new session, then close the old one with code 1000.

If the new session fails before step 5, drop it and keep the old one. Shards may hold different intents for a while. That is safe, because each shard records its own.

**Fingerprints**

- Messages: event name, message ID and `edited_timestamp`. Leave the content out, since it can differ between sessions.
- Interactions: the interaction ID.
- Everything else: a hash of the event name and the payload with sorted keys.
- Count repeats instead of using a set, because adding, removing and re-adding a reaction looks identical.
- When unsure, publish. A duplicate is better than a lost event.

### Growing the shard count

Start with the count Discord recommends in `GET /gateway/bot`, and save it. A shard can hold at most 2,500 servers.

- Grow by doubling. With `N` shards becoming `2N`, the servers on shard `p` move only to shards `p` and `p + N`.
- One worker runs the old shard and both new ones, so the handover above still works. It switches over once both are ready.
- Doubling also keeps the count a multiple of the number Discord requires for bots above 150,000 servers. If Discord closes with 4010, stop and tell the operator.
- Double automatically when any shard passes `RESHARD_AT` servers (default 1,800, must be under 2,500). This is on by default. With `AUTO_RESHARD=false`, only warn. A fixed `SHARDS` also turns it off.
- Check the login budget first: the doubling costs two logins per old shard, and 20% of the daily logins stay in reserve. Otherwise wait for the reset.
- Announce it on the status exchange as `shards.changed`: `doubling`, then `doubled`, or `stopped` when Discord refuses the new count. Intent changes wait until it is done.
- In a cluster, the active `control` runs the doubling. It asks the worker running each old shard to split it. That worker logs both new shards in with control's permits and switches over. Then `control` assigns the new shards to that worker.
- A restart or a `control` failover in the middle finishes the doubling. Shard `p` of `N` counts as replaced once both of its new shards are saved.
- The operator can double at any time with `dgw shards double`, which shows the cost first. A bot can ask the same with a `reshard` control request (with its bot key). Both work whatever `AUTO_RESHARD` and `RESHARD_AT` say, and are refused when `SHARDS` is set.
- Bots need no code for this: their queues follow the guild ID, not the shard, so each guild's events keep reaching the same queue. Only code that assumes a shard count should follow `shards.changed`.
- Any other change (a lower count, or a jump other than doubling) means setting `SHARDS` and a full restart with a gap.

### Assigning shards in a cluster

- Each worker reports how many shards it can hold. `control` spreads shards evenly and keeps room for one failed worker.
- A shard has a 30-second lease in PostgreSQL, renewed every 10 seconds. Each new lease gets a higher epoch from one global sequence.
- A worker never logs in or resumes without a valid lease.
- If PostgreSQL is unreachable, workers keep their open sessions and continue publishing, but do not reconnect dropped ones.
- For planned moves and updates, the old worker stops, waits for confirms, saves and closes with 4200. The new one resumes, so no login is spent.
- After a crash, another worker resumes once the lease expires.

### Saved state

| Data | Written |
| --- | --- |
| Shard session: session ID, resume URL, confirmed sequence, intents, epoch | Every 250 ms in SQLite. One batch per worker per second in PostgreSQL. |
| Services, instances, approvals | On change |
| Login budget | On every login |
| Guild state, if the cache is on | In batches |

The confirmed sequence is the highest one with every earlier event confirmed by RabbitMQ or deliberately skipped. Save only that one, never the last one received.

### Failures

| Failure | Response |
| --- | --- |
| Normal shutdown | Stop reading, wait up to 10 seconds for confirms, save, close with 4200. Closing with 1000 or 1001 would end the session. |
| Crash | Resume from the last confirmed sequence. Discord replays the rest with the same `message_id`. |
| RabbitMQ down | Hold up to 64 MB of unconfirmed events per worker. Beyond that, close with 4200, and resume when it returns. |
| Outage outlasts the session | Log in again within the budget and announce `events.gap`. Sessions stay resumable for only a few minutes. |
| Crash during a handover | The old session is still the saved one. Resume it and start the handover again. |
| Active `control` or `rest` dies | The standby takes over when the lease expires. |

## REST proxy

Every call to Discord’s REST API goes through the proxy, so all instances and the service itself share one view of the limits. It uses Discord’s own paths over HTTP, so existing libraries only need a different base URL.

| Limit | Handling |
| --- | --- |
| Per route and per channel, guild or webhook | One queue per bucket, grouped by `X-RateLimit-Bucket` and the main ID. Until the bucket is known, send one request at a time. |
| Global: 50 requests per second per bot | One token bucket. Set `REST_GLOBAL_PER_SECOND` if Discord has granted more. |
| Interaction callbacks | Exempt from the global limit. Send immediately. |
| 10,000 invalid requests per 10 minutes (401, 403 or 429, except shared 429s) | Above 8,000, answer locally with 503 `INVALID_REQUEST_BUDGET` until the window resets. Discord bans the IP, so all bots share the count. Above 4,000, bots with more than 200 of their own are refused first. |
| A 401 on the bot token | Stop all bot-token requests and report unhealthy. |

**One active proxy**

Only one `rest` process tracks limits, because splitting the count risks going over. One Go process can handle far more than Discord’s global limit, so a second is only for failover. A standby forwards requests to the active one and can send interaction callbacks itself. `control` reaches Discord only through the active `rest` process too, including the token check of a joining bot, which it proves with a key derived from `TOKEN_KEY`.

**Authentication**

- Only `dgw` holds the bot token. Instances send `Authorization: Bot <REST_PROXY_SECRET>`, and the proxy swaps in the real token.
- Look a secret up by its SHA-256, so timing reveals nothing and many bots cost no more than one. Reject a wrong one locally.
- `/interactions/:id/:token/callback` and `/webhooks/:id/:token` carry their own token, so they need no secret and get no bot token.
- Never log authorization headers or the tokens in those paths. Bind to a private address by default.

**Request handling**

- Accept `/api/v10/*`. Return Discord’s status, headers and body unchanged, except rate limit headers, which are removed.
- Buffer each body before sending, so a retry after a 429 sends it whole. Cap one body at 100 MB and all bodies at 256 MB, both configurable.
- Retry only 429s. Pass 5xx errors and timeouts to the caller, because retrying a `POST` at both ends can send a message twice.
- Wait at most 30 seconds in a queue, then answer 429 with `Retry-After`. Callers need a timeout of at least 60 seconds.
- If the caller disconnects before its request is sent, drop it.
- Label metrics by the `X-Dgw-Service` header.

## Guild state and commands

**Guild state**

An instance that joins late never sees the initial `GUILD_CREATE` events, so it asks for the state over HTTP.

- `GET /dgw/v1/guilds/{id}` returns one guild. `GET /dgw/v1/guilds?partition=n` streams one JSON object per line. `GET /dgw/v1/self` returns the bot user and application.
- The cache holds guilds, channels, roles and active threads, and with `GUILD_VOICE_STATES` also who is in voice (`voiceStates`; memory backend only, never saved, missing while unknown). Turn it off with `CACHE=off` on very large bots that don’t need it.
- Store one row per object, with the position of the event that last changed it. Update rows directly, without loading a whole guild.
- A resumed session does not resend guilds, so the cache is always saved.
- Initial `GUILD_CREATE` events are never published. Those for newly joined servers are.
- Clients consume first and fetch second. For each object the highest position wins, and deletions are remembered for 10 minutes.

**Cache backends**

| `CACHE` | Stores state in | Suits |
| --- | --- | --- |
| `memory` (standalone default) | Memory, with a SQLite snapshot | One process |
| `redis` (cluster default) | Redis or Valkey at `REDIS_URL` | Clusters, where workers share state |
| `off` | Nothing | Large bots that keep their own state |

- All backends implement one `Cache` interface, keyed by application ID, and pass the same tests.
- The memory backend saves a snapshot to SQLite every few seconds and at shutdown, and loads it at start. A resumed session does not resend guilds, so without the snapshot the cache would be empty after a restart.
- The Redis backend pipelines writes per shard. A Lua script applies a write only if the worker’s lease epoch and the event’s position are at least those already stored, so a stale worker cannot overwrite newer data.
- When a shard moves to another worker, its guilds are already in Redis.
- Keys start with `dgw:{appId}:`. Bots may read them directly, but the layout is versioned and the HTTP endpoints stay the supported interface. Document the layout after the m12 load tests.
- In cluster mode, PostgreSQL holds no cache data.

**Commands**

- A `command` request forwards opcode 3 (presence) or 8 (request guild members). Reject the rest.
- Discord disconnects a session that sends more than 120 events in 60 seconds. Allow 60 commands a minute per shard, then reply `RATE_LIMITED`.
- For opcode 8, use a unique `nonce` and return the matching chunks to the caller only.

**TypeScript client**

```ts
const bot = await connect({
  amqpUrl,
  restSecret,
  service: 'moderation',
  intents: ['GUILD_MESSAGES', 'MESSAGE_CONTENT'],
  events: ['MESSAGE_CREATE'],
});

bot.on('MESSAGE_CREATE', async (message) => {
  await bot.rest.post(/* ... */);
});
```

The client handles registration, heartbeats, partitions, acknowledgement and skipping recent duplicates. `bot.rest` is an `@discordjs/rest` client set up for the proxy with a 60-second timeout and no retries. Use `discord-api-types` for payloads.

## Framework wrappers (planned, not built)

Later releases will add wrappers so bots built on existing frameworks can use `dgw` with little change, such as discord.js, discord.py, JDA, Discord.Net, Serenity and disgo. None are built in these milestones, but the design must not block them.

**Rules to follow now**

- **The protocol is the contract, not the TypeScript client.** Everything a client does is defined in `spec/`: JSON Schemas for every control message, routing keys, AMQP properties, HTTP endpoints and error codes. A wrapper in any language must be writable from `spec/` alone.
- **Version it.** Every message carries `v`. `dgw` supports the current and previous major version, and rejects others with `UNSUPPORTED_VERSION`.
- **Keep Discord’s format.** Event bodies stay Discord’s raw `d`, so frameworks parse them with their own models. Never reshape or rename fields.
- **Rebuild what frameworks expect at start.** Frameworks fill their caches from `READY` and `GUILD_CREATE`. `GET /dgw/v1/ready?shard=n` returns a `READY` payload and the shard’s guilds as `GUILD_CREATE` payloads, in Discord’s format. Fields `dgw` doesn’t cache, such as members, presences and voice states, are left out and listed in the docs.
- **Keep the client core small.** Registration, heartbeats, partitions, acknowledgement and duplicate skipping form a core of a few hundred lines per language. Wrappers adapt the framework on top of it.
- **REST needs no wrapper.** Frameworks set their REST base URL to the proxy and the secret as the token. The proxy must accept any client’s headers, user agent and multipart uploads.
- **Commands map directly.** A framework’s gateway sends for presence and member requests become `command` messages. Voice stays out of scope.
- **Shards stay visible.** Frameworks tie events to a shard, so each message keeps `x-dgw-shard`. Wrappers turn off the framework’s own sharding and connection logic.

**Conformance tests**

Ship the fake Discord server and a fake `dgw` as a container image, with scripted scenarios: joining, events, duplicates, partitions moving, resumes, commands, REST rate limits and errors. Every client and wrapper must pass them. The TypeScript client is the first to do so.

**Option to keep open: a Gateway-compatible endpoint**

Some frameworks can’t be hooked easily. A future `dgw` role could speak Discord’s own Gateway protocol over WebSocket, so an unmodified framework only changes its gateway URL. [gateway-proxy](https://github.com/Gelbpunkt/gateway-proxy) works this way. Each WebSocket connection would map to one registration. Don’t build it, but don’t make choices that would rule it out.

## Build order

Build the milestones in order. Standalone comes first and is usable after milestone 9. Cluster mode builds on it.

### Commit rules

Commit each working step, not just each milestone. The repo owner is the only author.

**Set up before the first commit**

1. Create `.claude/settings.json` to turn off Claude Code’s attribution:

```json
{
  "attribution": {
    "commit": "",
    "pr": "",
    "sessionUrl": false
  }
}
```

1. Copy these commit rules into `CLAUDE.md`, so later sessions follow them.
2. Add a `commit-msg` hook in `.githooks/` and run `git config core.hooksPath .githooks`. It rejects messages containing a Claude or Anthropic `Co-Authored-By` line, a `Claude-Session` line or “Generated with Claude Code”.
3. Check `git config user.name` and `user.email`. If either is missing or belongs to Claude, ask the owner.

**While building**

- Commit whenever a small piece works and its tests pass. Expect several commits per milestone.
- Keep one logical change per commit, with its tests. Run `gofmt`, `go vet` and the relevant tests with `-race` first.
- Use Conventional Commits, such as `feat(broker): publish events with confirms`.
- Never commit tokens, `.env` files or state files.
- Tag each finished milestone `m1` to `m13`.
- Do not push, rewrite history or skip hooks unless the owner asks.

### 1. Repo and fake Discord

The fake server covers login, heartbeats, resume with replay, intent filtering, zstd, close codes, many shards, several sessions per shard, login limits and `GET /gateway/bot`. Tests can make it misbehave on demand.

- **Done when** a small test client can connect, receive an event, drop, resume and get the missed event.

### 2. Session client

- **Done when** it survives reconnect requests, invalid sessions, missed heartbeats and every documented close code.
- **Done when** unknown events pass through and the payload bytes are unchanged.

### 3. One shard into RabbitMQ

Use fixed intents from config. Add exchanges, routing keys, properties, confirms and reconnecting.

- **Done when** guild, direct-message and global events arrive under the right routing keys.

### 4. Saved state and resume

Add the `Store` interface, SQLite, confirmed sequence, shutdown and broker-outage handling.

- **Done when** a clean restart resumes with no login and no lost event.
- **Done when** `kill -9` during traffic loses nothing, and repeats keep their `message_id`.
- **Done when** stopping and starting RabbitMQ loses nothing while the session is still resumable.

### 5. Registration and the TypeScript client

Add control requests, queues, partitions, heartbeats and expiry. Intents still come from config.

- **Done when** two instances of one service split events, and two services each get a copy.
- **Done when** a service goes offline, returns and receives what it missed.
- **Done when** each guild’s events stay in order with 8 partitions while instances come and go.
- **Done when** a service with only `GUILD_MESSAGES` never receives a direct message.

### 6. Dynamic intents

Add the rules, policy, approval command and login budget. Use a plain close and login for now.

- **Done when** registering already-active intents causes no Discord traffic.
- **Done when** 20 registrations within a second cause one change.
- **Done when** an unapproved privileged intent is rejected and no other service is affected.
- **Done when** a change above the 5% cost waits for approval.

### 7. Handover without a gap

- **Done when** a handover under 200 events per second loses nothing, checked over 50 seeded runs.
- **Done when** a failed new session leaves the old one publishing.
- **Done when** a crash at each handover step recovers.

### 8. REST proxy

Add REST routes, rate limit headers, 429s and 5xx errors to the fake server.

- **Done when** four client processes flooding one channel cause no 429 once the bucket is known.
- **Done when** requests across many channels never exceed the global limit in total.
- **Done when** interaction callbacks go out immediately while other queues are full.
- **Done when** a file upload that first gets a 429 arrives intact on the second try.
- **Done when** a 5xx on a `POST` reaches the caller and Discord saw the request once.
- **Done when** a wrong secret is rejected locally and no token appears in the logs.

### 9. Guild state, commands and a first real run

Add the cache, HTTP state endpoints, commands, health checks, metrics, a compose file and an echo bot. Key all stored state, cache entries and REST limits by application ID, while still running one bot from DISCORD_TOKEN. That setting is a temporary shortcut, removed in m11.

- **Done when** a late joiner’s state matches the fake server’s while channels are being changed.
- **Done when** two instances requesting members at once each get only their own chunks.
- **Done when** the echo bot works against a real test bot. Ask the owner for this step.

### 10. Many shards in one process

Add `max_concurrency`, batched handovers and growth by doubling.

- **Done when** 64 shards start without breaking the login limits.
- **Done when** doubling from 4 to 8 shards under traffic loses nothing.

### 11. Cluster mode

Add PostgreSQL, the three roles, leases, epochs, shard moves and standbys. Add bots joining and leaving through registration, the join policy, per-bot vhosts, per-bot limits and the Redis or Valkey cache backend. Remove DISCORD_TOKEN: from here on, every bot joins through registration, in standalone mode too. Run the earlier tests against both stores.

- **Done when** a rolling update of every worker uses no logins and loses nothing.
- **Done when** killing a worker moves its shards, and they resume elsewhere without loss.
- **Done when** killing the active `control` or `rest` process recovers within 45 seconds.
- **Done when** a PostgreSQL outage does not stop open sessions from publishing.
- **Done when** doubling the shard count in a cluster under traffic loses nothing, logs in only the new shards, and a `control` failover afterwards needs no login.

- **Done when** a second bot registering starts its shards with no operator action, and the first bot sees no change.
- **Done when** a bot with no instances for `BOT_TTL` has its sessions closed and its token, state, queues and vhost deleted.
- **Done when** a redeploy inside `BOT_TTL` causes no logins.
- **Done when** a revoked token or a used-up login budget stops only that bot.
- **Done when** bot A’s RabbitMQ credentials and REST secret cannot reach bot B’s queues or token.
- **Done when** a registration without the join key, or over plain AMQP, is refused and nothing is created.

- **Done when** a shard moved to another worker serves its guilds from Redis without a new login.
- **Done when** a worker with an expired lease cannot overwrite newer cache data in Redis.
- **Done when** the cache tests pass against the memory and Redis backends alike.

- **Done when** any bot sending the correct key and a valid token starts with no other check, and `dgw` refuses to start without `JOIN_KEY_HASH` or with a key under 32 characters.
- **Done when** repeated wrong keys are slowed down, and no key or token appears in logs, metrics or saved state.

### 12. Load tests and sizing

Measure both modes with the load generator, including presence-heavy traffic. These are targets, not known results.

- **Target:** one worker with 4 cores carries 200 shards and 20,000 published events per second.
- **Target:** the service adds under 50 ms at the 99th percentile while RabbitMQ keeps up.
- **Target:** standalone with one small server uses under 50 MB of memory.
- **Done when** a simulated 2,000-shard cluster starts, updates and hands over correctly. Run it at reduced traffic if the hardware requires.
- **Done when** the docs have a sizing table from measured results.

### 13. Ready for the public

- **Done when** a newcomer can go from the README to a working bot with one compose file and a join key, while the bot’s client brings its own token.
- **Done when** `dgw doctor` checks the join settings, each joined bot’s token and privileged intents, RabbitMQ, the store and the login budget, and explains each problem.
- **Done when** CI builds multi-platform binaries and container images, and runs all tests.
- **Done when** the docs cover the protocol, every setting, standalone, cluster, upgrades, security and writing a client.
- **Done when** Kubernetes manifests pass the cluster tests.
- **Done when** upgrades keep working between versions, with database migrations and a protocol version check.
- The service sends no telemetry. The owner chooses the licence and approves any publishing.

- **Done when** `spec/` fully describes the protocol, and the conformance test image runs the TypeScript client through every scenario.
- **Done when** `GET /dgw/v1/ready` output loads into discord.js’s cache without errors.

### 14. Without RabbitMQ

Add `TRANSPORT=gateway` to `dgw all` and to the TypeScript client, and make one process carry thousands of small bots.

- **Done when** the end-to-end tests pass on both transports.
- **Done when** killing an instance, or dgw, under traffic loses nothing.
- **Done when** a compose file runs dgw and a bot with no other service.
- **Target:** one process carries 1,000 bots and more, at most 1 MB of memory each and under 10 ms at the 99th percentile.

## Assumptions to confirm

- **Many bots behind one IP:** the plan assumes Discord accepts the connections and logins of thousands of bots from one address. Only the fake server has been tested.

- **Interactions during a handover:** the plan assumes both sessions receive each interaction. Check with the real bot in milestone 9. If only one does, publish interactions from both during the overlap.
- **Resuming from a second worker:** the plan assumes a resume elsewhere ends the old connection. Check in milestone 9, because it protects against two workers publishing the same shard.
- **Guild member requests:** check Discord’s current intent requirements for opcode 8 before milestone 9.
- **Large-bot behaviour:** rules above 150,000 servers can be tested only against the fake server. Ask for volunteers with large bots before calling that support stable.
- **Numbers:** timeouts, buffer sizes and limits are starting points. Make them configurable.

## Prior art

None of these lets an instance change the gateway’s intents at runtime. All were read from source on 17 December 2026.

| Project | Worth studying for |
| --- | --- |
| [Spectacles Gateway](https://github.com/spec-tacles/gateway) (Go) | zstd streams, saved sessions and AMQP publishing. It resumes without checking for changed intents, so don’t copy that part. |
| [Sandwich Daemon](https://github.com/WelcomerTeam/Sandwich-Daemon) (Go) | Login handling and state queries. |
| [gateway-proxy](https://github.com/Gelbpunkt/gateway-proxy) (Rust) | Rebuilding state for late joiners. Its README reports 225 shards using 11.7 GB of memory with most caching on. |
| [rateway](https://github.com/Kenvyra/rateway) (Rust) | Instances binding their own events. Last commit in 2021. |
| [disgo](https://github.com/disgoorg/disgo) (Go) | Gateway protocol details and REST buckets. |

## Sources

- [Discord Gateway documentation](https://docs.discord.com/developers/events/gateway.md): intents, resume, login limits and sharding
- [Discord rate limit documentation](https://docs.discord.com/developers/topics/rate-limits.md): REST buckets, global limit and invalid requests
- [RabbitMQ consumers](https://www.rabbitmq.com/docs/consumers) and [quorum queues](https://www.rabbitmq.com/docs/quorum-queues): single active consumer and queue features
