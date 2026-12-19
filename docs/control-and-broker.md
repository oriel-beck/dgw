# Control, broker, RabbitMQ admin and join keys

Code documentation for four internal packages:

| Package | Files | Role |
| --- | --- | --- |
| `internal/control` | `server.go`, `protocol.go`, `service.go`, `topology.go`, `intents.go`, `commands.go`, `reshard.go`, `remove.go` | Answers control requests from bot instances over AMQP; owns services, instances, queues, bindings, partition assignment and the shards' intents. |
| `internal/broker` | `routing.go`, `publisher.go`, `pool.go` | Exchange/queue names, routing keys and slots, and a confirming, self-reconnecting publisher (plus a per-bot pool of them). |
| `internal/rabbitadmin` | `admin.go` | Small client for the RabbitMQ management HTTP API (vhosts, users, permissions, limits, policies). |
| `internal/joinkey` | `joinkey.go`, `tokenkey.go` | Argon2id join key hashing/verification (`JOIN_KEY_HASH`) and `Box`, the AES-256-GCM sealer for secrets saved in the store (`TOKEN_KEY`). |

The wire protocol itself (message fields, codes, names) is the contract in
`spec/`; this document describes how the Go code implements it.

## How they fit together

- **`broker`** is the shared vocabulary. `broker.Names` produces every
  exchange and queue name under a namespace, `broker.RoutingKey` builds the
  key each event is published with, and `broker.Publisher` / `broker.Pool`
  publish events with confirms. Shards (`internal/shard`) and the gateway
  (`internal/gateway`) import it for publishing; `control` imports it for names,
  `SlotKeys` and `DeclareExchanges`.
- **`control`** is the per-bot control plane. A `control.Server` consumes
  requests (`register`, `heartbeat`, `unregister`, `command`, `reshard`),
  declares each service's topology in the bot's `broker.Endpoint`, and drives
  intent changes through the `Fleet` interface (implemented in
  `internal/gateway`). It persists services and pending intent changes through
  `store.Store`.
- **`rabbitadmin`** is used by the gateway's bot provisioning
  (`internal/gateway/provision.go`, `bots.go`) and `cmd/dgw/main.go` to create
  a vhost and user per bot when isolation needs them.
- **`joinkey`** is used by config loading, the gateway (registration,
  REST, token checks) and the `dgw keygen` / bot key commands: `Verifier`
  checks the join key an instance sends, and `Box` encrypts tokens and
  passwords at rest and MACs data between dgw processes.

---

## `internal/broker`

### Names and routing (`routing.go`)

`Endpoint{URL, Names}` is where one bot's events, queues and status messages
live: a RabbitMQ URL (vhost + user) and the names in it. Per the doc comment,
with `ISOLATION=vhost` it is the bot's own vhost and `NAMESPACE`; with
`ISOLATION=prefix` it is `AMQP_URL` and namespace `<NAMESPACE>-<app>`.

`Names{Namespace}` methods (`N` = namespace):

| Method | Name | Kind / use |
| --- | --- | --- |
| `Events()` | `N.events` | topic exchange for Discord events |
| `Control()` | `N.control` | direct exchange for instance requests |
| `Status()` | `N.status` | topic exchange for status announcements |
| `ControlQueue()` | `N.control.requests` | queue bound to `Control()` with `ControlKey` (`"request"`) |
| `ServiceExchange(svc)` | `N.s.<svc>` | per-service topic exchange |
| `PartitionQueue(svc, p)` | `N.q.<svc>.<p>` | shared-mode partition queue |
| `InteractionsQueue(svc)` | `N.q.<svc>.interactions` | the service's `INTERACTION_CREATE` events |
| `InstanceQueue(svc, id)` | `N.q.<svc>.i.<id>` | broadcast-mode per-instance queue |

**Slots.** `Slots = 64`; `Slot(id) = (id >> 22) % 64` (the snowflake's
timestamp bits), so a guild always maps to one slot.

**`RouteEvent(name, guildID, channelID, id) Route`** picks the scope:

1. `guildID != 0` → `spec.ScopeGuild` (`"guild"`), ID = guild ID.
2. `GUILD_CREATE` / `GUILD_UPDATE` / `GUILD_DELETE` with `id != 0` → guild
   scope keyed by the guild's own `id`.
3. `channelID != 0` → `spec.ScopeDM` (`"dm"`), ID = channel ID.
4. Otherwise `spec.ScopeGlobal` (`"global"`), ID 0, slot 0.

**`RoutingKey(name, r)`** returns `{EVENT}.{scope}.{slot}.{id}`, e.g.
`MESSAGE_CREATE.guild.17.81384788765712384`.

**`SlotKeys(p, n)`** returns the binding keys giving partition `p` of `n` its
slots: `"#"` if `n <= 1`, otherwise `*.*.<s>.*` for every slot `s` with
`s % n == p`.

### Exchanges (`publisher.go`)

- `Exchange{Name, Kind}`.
- `BotExchanges(n)` → `events` and `status`, both topic.
- `ControlExchange(n)` → `control`, direct.
- `DeclareExchanges(ch, n, exs...)` declares the given exchanges (durable,
  not auto-delete); with none it declares the bot's exchanges plus control.

### `Publisher` (`publisher.go`)

`NewPublisher(PublisherConfig) *Publisher` starts a background goroutine
(`run`) that connects and keeps reconnecting. Config defaults:
`MaxPendingBytes` 64 MB, `ConnectionName` `"dgw"`, `MinBackoff` 500 ms,
`MaxBackoff` 30 s.

`Message{Exchange, RoutingKey, Publishing, Confirmed}`: `Confirmed`, if set,
is called once RabbitMQ acks the message, on a single goroutine, in publish
order (except re-published nacks).

Mechanics:

- **Queues of work.** Under `mu`/`cond`, `outbox` holds messages waiting to
  be published and `unconfirmed` holds those published on the current
  channel, in delivery-tag order. `pendingBytes` sums body sizes of both.
- **Backpressure.** `Publish(ctx, m)` blocks while
  `pendingBytes + size > MaxPendingBytes` (a message larger than the limit is
  accepted when nothing else is pending), until room appears, `ctx` is done
  (`wakeOnDone` broadcasts on the cond) or the publisher closes
  (`ErrClosed`).
- **Session.** `session()` dials with a 10 s heartbeat and the
  `connection_name` property, opens a channel, declares `BotExchanges`, puts
  the channel in confirm mode (`ch.Confirm(false)`) and listens on
  `NotifyPublish` (buffer 8192). It then **prepends `unconfirmed` to
  `outbox`**, so anything unconfirmed on the previous connection is
  re-published first, in order — delivery is at least once.
- **Publish loop.** Pops the head of `outbox`, records
  `ch.GetNextPublishSeqNo()` as its tag, appends it to `unconfirmed`, then
  publishes. A publish error marks the connection `broken`; the message stays
  in `unconfirmed` for the next session.
- **Confirm loop.** `confirmLoop` matches each confirmation to
  `unconfirmed[0]` by tag. Ack: subtract its size from `pendingBytes`, wake
  waiters, call `Confirmed`. Nack: move it to the **front** of `outbox` to be
  published again. An out-of-order tag is logged as an error.
- **Breakage.** A watcher goroutine waits on connection close, channel close
  or stop, then sets `broken` and wakes the loop. `run` retries with
  `backoff(min, max, failures)`: `min << (failures-1)` capped at `max`,
  jittered into `[d/2, d]`; failures reset after a session that ended
  cleanly.
- **Close(ctx).** Stops accepting messages, waits until everything is
  confirmed or `ctx` is done, stops the loop, and returns an error naming how
  many messages were left unconfirmed.
- `Connected()` (atomic) and `PendingBytes()` expose state for health checks.

### `Pool` (`pool.go`)

One bot's publishers, one connection per group of shards:

- `PoolGroup = 50` consecutive shards share a connection; at most
  `PoolMax = 16` connections. `For(shard)` uses index
  `max(shard,0) / 50 % 16`, so a shard always publishes on the same
  connection (keeping its events in order) and indices wrap around.
- Publishers are created lazily on first `For`; index `i > 0` gets the
  connection name `<name>-<i>`. `NewPool` opens index 0 immediately; it also
  carries messages of no shard (`Pool.Publish`).
- Each publisher gets the full `MaxPendingBytes`.
- `Connected()` is true only if every open publisher is connected;
  `PendingBytes()` sums them; `Connections()` counts them.
- `Close(ctx)` marks the pool closed and closes every publisher (joining
  errors); a publisher created afterwards is closed at once.

---

## `internal/control`

### Protocol types (`protocol.go`)

- `Version = 1`; `SupportedVersions = []int{Version}`.
- Request types: `TypeRegister`, `TypeHeartbeat`, `TypeUnregister`,
  `TypeCommand`, `TypeReshard`, and `TypeRotateCredentials` (answered by the
  bot manager, not by `Server`; `decode` rejects it).
- Statuses: `StatusActive`, `StatusPending`, `StatusApprovalNeeded`,
  `StatusRejected`, `StatusRemoved`, `StatusOK`.
- Codes: `CodeIntentNotAllowed`, `CodeEventNotCovered`,
  `CodeQueueConfigConflict`, `CodeBadRequest`, `CodeUnknownInstance`,
  `CodeRateLimited`, `CodeNotConnected`, `CodeUnsupportedVersion`,
  `CodeJoinKeyInvalid`, `CodeJoinRateLimited`, `CodeBotTokenInvalid`,
  `CodeBotKeyInvalid`, `CodeInsecureTransport`, `CodeUnavailable`,
  `CodeReshardRefused`. The join/bot/transport codes are defined here but
  emitted by the bot manager in `internal/gateway`.
- Modes/orderings: `ModeShared` (default), `ModeBroadcast`; `OrderingGuild`
  (default), `OrderingNone`; `MaxPartitions = 64`. Default queue limits:
  600 s message TTL, 1 GiB max bytes.
- `Request` — `type`, `v`, `service`, `instanceId`, `intents` (raw JSON),
  `events`, `mode`, `ordering`, `partitions`, `queue` (`QueueOptions`:
  `messageTtlSeconds`, `maxBytes`), `removeService`, `removeBot`, `bot`
  (`BotAuth{Token, Key}`, whose `LogValue` returns `"[hidden]"`), `joinKey`,
  `op`, `d`.
- `Reply` — `status`, `code`, `message`, `queues`, `partitions`,
  `interactionsQueue`, `missingIntents`, `blockedIntents`, `shardsReady`,
  `heartbeatSeconds`, `restUrl`, `restSecret`, `nonce`, `retryAfterMs`,
  `supportedVersions`, `applicationId`, `broker` (`BrokerLogin{Vhost,
  Username, Password}`), `botKey`, `reshard` (`ReshardResult{From, To,
  Doubling}`). List fields are always non-nil (`[]`) in replies.
- `ReshardRefused{Reason}` is the error `Config.Reshard` returns to mean
  `RESHARD_REFUSED`.
- `Reject(code, retryAfter, format, args...)` builds an exported rejected
  reply; internally `reject(...)` returns a `*rejection` (code, message,
  missing intents, retry-after) turned into a `Reply` by `reply()`.
  `UNSUPPORTED_VERSION` replies include `SupportedVersions`.

**Validation.**

- `decode(body)` parses JSON, checks `v` ∈ `SupportedVersions`, the type,
  `service` against `^[a-z0-9][a-z0-9_-]{0,62}$` and `instanceId` against
  `^[A-Za-z0-9_-]{1,64}$`.
- `validateRegister(r)` produces a `registration`: `intents` is required and
  parsed by `parseIntents` (a bitfield number or a list of names via
  `spec.ParseNames`); events must match `^[A-Z0-9_]{1,64}$`; mode, ordering,
  partitions (1–64, broadcast requires 1) and queue limits (non-negative;
  positive values override defaults) are checked; finally
  `spec.Uncovered(intents, events)` must be empty, else
  `EVENT_NOT_COVERED`.

### `Config` and `Server` (`server.go`)

`New(ctx, Config)` fills defaults, validates, loads saved services from
`Store.LoadServices` (unreadable ones are logged and skipped) and, if
`AppIntents` is set, reads the application's privileged intents once.

Notable `Config` fields and defaults:

| Field | Default / meaning |
| --- | --- |
| `AMQPURL`, `Names` | where requests arrive (control exchange/queue) |
| `Bot` (`broker.Endpoint`) | where the bot's exchanges, queues and status live; zero → `AMQPURL`/`Names` |
| `Store` | services and intent state |
| `Intents` | always requested (`INTENTS`) |
| `Allowed` | permitted intents (`ALLOWED_INTENTS`); 0 → every non-privileged known intent plus the privileged ones `AppIntents` reports |
| `AppIntents`, `AppCheckMin` (10 s), `AppRefresh` (1 m), `BlockBackoffMax` (1 h) | privileged-intent discovery and unblocking |
| `Policy` | `auto` (default), `approve`, `locked` |
| `Fleet`, `Budget` | shard intents / login budget; a `Fleet` requires a `Budget` |
| `ChangeDelay` (5 s), `ChangeDelayMax` (15 s), `ChangeRetry` (1 m), `IdentifyInterval` (5 s) | intent change debounce/retry/estimates |
| `QueueType` | `classic` (default) or `quorum` |
| `HeartbeatInterval` (15 s), `InstanceTimeout` (60 s), `ServiceTTL` (24 h), `ExpiryInterval` (1 s) | liveness |
| `ShardsReady`, `Reshard`, `Commands` | optional hooks; without `Reshard`/`Commands` those requests are refused |
| `RestURL`, `RestSecret` | passed to instances in replies |
| `MinBackoff` (200 ms), `MaxBackoff` (15 s), `ConnectionName` (`"dgw control"`), `Logger` | connection |
| `Requests` (`<-chan Inbound`), `Send` | bot-manager mode: requests come from a shared control queue; `Requests` requires `Send` |
| `Observe`, `Live` | test hook for request/reply; live-instance count callback |

`Inbound{Body, ReplyTo, CorrelationID, Done}` is one request handed over by
the bot manager; `Done` receives the reply.

`Server` keeps **all state on one goroutine** (the `serve` loop); only
`desiredNow` (atomic) and the `chunkRouter` (mutex) are touched from
elsewhere.

### The AMQP RPC loop

`Run(ctx)` loops `serve` and reconnects with jittered exponential backoff
(`MinBackoff << (failures-1)` capped at `MaxBackoff`, then `[w/2, w]`).
Events keep flowing while control is down; only registrations wait.

`serve(ctx)`:

1. Dials the **bot connection** (`Bot.URL`, name `"<ConnectionName> (bot)"`),
   declares `BotExchanges`.
2. Unless `Requests` is set, dials `AMQPURL`, declares the control exchange,
   declares `ControlQueue()` (durable, `x-message-ttl` 30000 ms — stale
   requests are useless), binds it with `ControlKey`, sets `Qos(50)` and
   consumes it exclusively with manual acks.
3. Builds the `topology` on the bot connection and re-`ensure`s every saved
   service (resetting instances' `lastSeen`, since heartbeats could not
   arrive). A non-conflict error aborts the connection; `errConflict` is
   logged and skipped.
4. Selects over: context done; connection / bot connection closed (returns
   to reconnect); the `ExpiryInterval` ticker (`expire`, `noteLive`, refresh
   app flags while intents are blocked and `AppRefresh` has passed,
   `evaluate`); `results` (`finish` an intent change); chunk router output
   (send `GUILD_MEMBERS_CHUNK`); `Requests` (bot manager); and AMQP
   deliveries.
5. For an AMQP delivery: `handle` → `Observe` → `noteLive` → if `ReplyTo`
   is set, publish the JSON reply to the default exchange with routing key
   `ReplyTo` and the same `CorrelationId` (5 s timeout) → `Ack`.

`handle` decodes and dispatches by type to `register`, `heartbeat`,
`unregister`, `command` or `reshard`, logging rejections.

### Services and instances (`service.go`)

`service` (saved as JSON via `Store.SaveService`): `Name`, `Mode`,
`Ordering`, `Partitions`, `TTLMs`, `MaxBytes`, `Intents` (union of the
instances' intents; kept after the last instance leaves until expiry),
`Instances map[string]*instance`, `EmptySince` (Unix ms), `Bound` (routing
keys bound from the events exchange — saved so a restart can remove
unwanted ones) and `Interactions`.

`instance`: `Intents`, `Events`, `Registered` (Unix ms), unexported
`lastSeen`.

Helpers: `newService`, `conflicts` (any queue setting differs),
`updateIntents` (OR of live instances; no-op when empty), `marshal` /
`unmarshalService` (resets `lastSeen` to now so instances get a full
timeout).

**Bindings.** `wanted()` returns the sorted union of
`spec.Bindings(in.Intents, in.Events)` over live instances, mapped by
`bindingKey`: `EVENT.#` for `spec.AnyScope`, else `EVENT.<scope>.#`.
`INTERACTION_CREATE` is pulled out into the `interactions` flag. With no
live instances it returns `ok=false`, and bindings are left as they are.

**Partition assignment.** `partitionsFor(id)`:

- broadcast → none (the instance consumes its own instance queue);
- `ordering=none` → every partition `0..Partitions-1` for every instance;
- `ordering=guild` → instances are ordered by `instanceIDs()` (oldest
  `Registered` first, ties by ID); the instance at index `i` gets
  partitions `i, i+n, i+2n, …` (`n` = live instances). Each partition has
  exactly one owner; instances beyond the partition count get none.

### Registration, heartbeat, unregister, expiry

**`register`**: `validateRegister` → `checkIntents` → if the service exists
with other queue settings, `QUEUE_CONFIG_CONFLICT`; else create it. The
instance is added/updated (keeping its original `Registered` time), and
`EmptySince` cleared. A new service is `ensure`d; broadcast services
declare the instance queue; then `topo.bind` applies `wanted()`. Any
failure calls `undo` (removing a newly added instance from an existing
service) and rejects (`QUEUE_CONFIG_CONFLICT` for `errConflict` /
instance-queue errors, otherwise `BAD_REQUEST`). On success:
`updateIntents`, `noteDesired`, `save`, and reply with `active(sv, id)`.

**`active`** builds the live-instance reply: `HeartbeatSeconds`
(≥ 1), `RestURL`/`RestSecret`, status and intent lists via `statusFor`,
`Partitions`, `Queues` (instance queue for broadcast, then the partition
queues), `InteractionsQueue` if bound, and `ShardsReady` as `"ready/total"`.

**`heartbeat`**: unknown service/instance → `UNKNOWN_INSTANCE` (the
instance registers again); otherwise update `lastSeen` and return `active`.

**`unregister`** always replies `StatusRemoved`. With `removeService` it
calls `removeService` (deletes topology, forgets the service in the store);
otherwise `dropInstance(..., deleteQueue=true)`.

**`dropInstance`** deletes the instance, deletes its broadcast queue if
asked, recomputes intents, and either sets `EmptySince` (last instance) or
re-binds to the remaining instances' `wanted()` keys; then saves.

**`expire`** (each tick) drops instances silent longer than
`InstanceTimeout` *without* deleting broadcast queues (they expire on their
own after 5 minutes unused, in case the instance returns), and removes
services empty for longer than `ServiceTTL`.

`noteLive` calls `Config.Live` with the total live-instance count when it
changes.

### RabbitMQ topology (`topology.go`)

`topology{conn, ch, names, queueType}` performs idempotent declarations, so
the whole topology is re-declared after each reconnect. `do(f)` reopens the
channel if closed and wraps AMQP `PRECONDITION_FAILED` as `errConflict`
("exists with other settings").

Queue arguments (`queueArgs`): `x-queue-type` (classic/quorum),
`x-message-ttl`, `x-max-length-bytes` = `MaxBytes`, `x-overflow` =
`drop-head`.

`ensure(s)` declares:

- the service's topic exchange `N.s.<svc>`;
- **shared mode**: each partition queue, with `x-single-active-consumer` when
  `ordering=guild`, bound to the service exchange with `SlotKeys(p,
  Partitions)`;
- **broadcast mode**: an instance queue per instance (`declareInstanceQueue`:
  always classic, `x-expires` 5 min, bound with `#`);
- exchange-to-exchange bindings from `N.events` to the service exchange for
  every key in `Bound`;
- the interactions queue if `Interactions` (`bindInteractions`: TTL
  2500 ms — Discord wants a response within 3 s — bound **directly** from
  `N.events` with `INTERACTION_CREATE.#`, bypassing the service exchange).

So event flow is: publisher → `N.events` (key `EVENT.scope.slot.id`) →
`N.s.<svc>` (via `EVENT.scope.#` bindings) → partition queue (via
`*.*.<slot>.*`) or instance queue (`#`).

`bind(s, keys, interactions)` diffs against `s.Bound`: adds missing
exchange bindings, removes stale ones, binds the interactions queue when
newly wanted, or unbinds it when no longer wanted (the queue stays; its
contents expire within seconds). It records the result in `s`.

`instance` / `removeInstance` declare or delete one broadcast queue.
`remove(s)` deletes the service exchange (and with it its bindings), the
interactions queue, every partition queue and every instance queue.

**`Remove(ctx, bot, store)`** (`remove.go`) is used when a bot leaves:
after its control server and shards stop, it loads saved services, removes
each service's topology, then deletes the bot's exchanges. It does not
touch the store.

### Intents and policies (`intents.go`)

Interfaces and types:

- `Fleet` — `ShardIntents() map[int]uint64` (each shard session's intents,
  including both shard counts during a doubling) and
  `Handover(ctx, id, intents) error` (move a shard to a new session without
  a gap; on refusal the shard keeps its session and the error is a
  `*session.CloseError`).
- `Budget{Total, Remaining, ResetAfter, MaxConcurrency}` — Discord's
  `session_start_limit`.
- `Pending` — a change awaiting approval (intents, names, added names,
  shards, cost, estimated seconds, budget, reason, created), saved under
  store key `intents.pending`.
- `Approval{Intents, Approved}` — written by `dgw intents approve`
  (`Approve`) under `intents.approval`; `LoadPending` reads the pending one.
- `intentState` — loop-owned: `blocked`, `unblockAfter`, `backoff`,
  `lastGrow`, `pendingSince`, `changing`, `awaiting`, `retryAt`,
  `lastDesired`.

Key computations:

- `desired()` = `Config.Intents` OR every service's `Intents`, minus
  `blocked`. `Desired()` is for use before `Run`; `DesiredNow()` reads the
  atomic snapshot from any goroutine.
- `activeAll()` = AND of all shards' intents (or `Config.Intents` without a
  `Fleet`).
- `allowed()` = `Config.Allowed`, or known non-privileged intents plus
  `appPriv`.
- `statusFor(reply, want)`: `MissingIntents` = `want` not on every shard;
  `BlockedIntents` = `want` ∩ blocked. Status is `active` if nothing is
  missing, `approval_needed` if everything missing is in the awaited change,
  else `pending`.

**`checkIntents`** (on register): `recheckApp` first re-reads app flags if
privileged intents would be refused and `AppCheckMin` has passed. Then
`INTENT_NOT_ALLOWED` (with `missingIntents`) if any intent is not allowed,
or was refused by Discord, or — under **`locked`** — is not already active
on every shard.

**Policies.**

- **`auto`**: changes apply automatically unless they cost more than
  `AutoCostShare` (5 %) of the daily login total, in which case they need
  approval.
- **`approve`**: every change needs an operator approval.
- **`locked`**: registrations may only use intents already active; the
  shards' intents are never grown by registrations.

**Change lifecycle.**

1. `noteDesired` (after register/remove) updates `desiredNow` and records
   `lastGrow` when the desired set grew.
2. `evaluate` (each tick, needs a `Fleet`, not while `changing`) lists shards
   missing desired intents. None → clear any awaiting/pending change.
   Otherwise it debounces: waits until `retryAt`, and until `ChangeDelay`
   after the last growth (but at most `ChangeDelayMax` after the change first
   became needed). If a change is awaiting approval it checks `approved`
   (stored approval covers the intents and is not older than the pending
   change); unchanged and unapproved → keep waiting. Then it starts
   `change` in a goroutine.
3. `change` reads the `Budget`. Cost = number of shards; reserve =
   max(shard count, ⌈`ReserveShare` (20 %) × total⌉). Unless approved,
   `approve` policy or an over-5 % cost returns an approval request. If
   `Remaining - cost < reserve` it is postponed for budget. Otherwise it
   hands over **one shard first**; if Discord closes it with 4013/4014,
   `refused` guesses the blocked intents (privileged added intents for 4014,
   unknown bits for 4013, else all added). After the first succeeds the rest
   hand over concurrently (sessions wait for their identify permits).
4. `finish` (on the loop) handles the `outcome`:
   - applied → clear pending, announce `intents.active`;
   - approval → save `Pending`, announce `intents.approval_needed` (once per
     intent set);
   - blocked → add to `blocked`; if the app flags already enable them,
     back off (doubling, between `AppRefresh` and `BlockBackoffMax`) before
     `refreshApp` may unblock them; announce `intents.blocked`;
   - otherwise (budget or shard failure) → retry after `ChangeRetry`.
5. `refreshApp` unblocks blocked intents once the application flags enable
   them and `unblockAfter` has passed.

`announce` publishes `{"v","type","at","data"}` JSON to the bot's
`N.status` exchange with the type as routing key and AMQP `Type`.
`estimate(cost, maxConcurrency, interval)` = ⌈cost / maxConcurrency⌉ ×
interval, in seconds.

### Gateway commands (`commands.go`)

`Commander` — `ShardIDs()`, `GuildShard(guild)`, `Send(ctx, id, op, d)`.

`command` accepts only:

- `OpPresenceUpdate` (3): `d` must be an object; sent to **every** shard.
- `OpRequestGuildMembers` (8): `d.guild_id` must be one snowflake string,
  `query` or `user_ids` must be set, and the request needs a `reply_to`.
  It goes to `GuildShard(guild)`; dgw overwrites `d.nonce` with
  `newNonce()` = `"dgw"` + 24 hex chars.

Rate limiting: `commandLimiter` allows `CommandsPerMinute = 60` per shard in
a sliding 1-minute window (Discord closes sessions above 120 payloads/min;
heartbeats need some). Over the limit → `RATE_LIMITED` with `retryAfterMs`.
If no shard accepted the send → `SHARD_NOT_CONNECTED`; partial success
replies `ok` with a "sent on X of Y shards" message.

Member chunks: `chunkRouter` maps nonces to `chunkTarget{replyTo,
correlationID, expires}` (TTL 2 min, refreshed per chunk, dropped after the
last `chunk_index`). Shards pass every `GUILD_MEMBERS_CHUNK` to
`Server.OnChunk`; `route` returns true for any dgw nonce
(`CommandNonce`) — such chunks are never published as events — and queues
matching ones (buffer 1024, dropped if full) for the loop, which sends them
to the requester's reply queue with type `GUILD_MEMBERS_CHUNK` and the
original correlation ID.

### Resharding (`reshard.go`)

`reshard` calls `Config.Reshard`: absent → `BAD_REQUEST`;
`*ReshardRefused` → `RESHARD_REFUSED`; other errors → `UNAVAILABLE` with a
1-minute retry; success → `ok` with `Reply.Reshard` (`from`, `to`,
`doubling`).

---

## `internal/rabbitadmin` (`admin.go`)

A minimal management API client. Every call is repeatable: PUT creates or
updates, and DELETE of something missing (404) succeeds.

- `New(rawURL)` parses `http(s)://user:password@host:15672[/prefix]`,
  requires credentials, strips them from the stored base URL and trims a
  trailing `/`; HTTP timeout 15 s. `String()` prints the URL without the
  password.
- `do(ctx, method, path, body, out)` sends JSON to `<base>/api<path>` with
  basic auth, reads at most 1 MiB of response, and returns `*Error{Method,
  Path, Status, Body}` for non-2xx. Path segments are escaped with
  `url.PathEscape` (`esc`).
- `Check` calls `GET /whoami` and requires the `administrator` tag (tags as
  a list in RabbitMQ 4.x, a comma-separated string before).
- Vhosts: `PutVhost`, `DeleteVhost`, `VhostExists` (404 → false).
- Users: `PutUser(user, password)` (no tags, so it cannot use the
  management API), `DeleteUser` (RabbitMQ closes its connections),
  `Users(prefix)` lists names with a prefix.
- `PutPermissions(vhost, user, Permissions{Configure, Write, Read})`
  (regexes over resource names).
- `PutVhostLimit(vhost, name, value)` (e.g. `max-connections`,
  `max-queues`), `PutUserLimit(user, name, value)` (`max-connections`,
  `max-channels`).
- `PutPolicy(vhost, name, Policy{Pattern, ApplyTo, Priority, Definition})`.

---

## `internal/joinkey`

### Join keys (`joinkey.go`)

The join key is the shared secret an instance sends to make a bot join. dgw
stores only Argon2id hashes (`JOIN_KEY_HASH`) as PHC strings:
`$argon2id$v=19$m=<KiB>,t=<passes>,p=<lanes>$<salt>$<hash>` (unpadded
standard base64).

- `MinKeyLength = 32` characters (runes); `CheckLength` enforces it.
- `Generate()` → 32 random bytes, unpadded base64url (43 chars).
- `Hash(key)` → new hash with RFC 9106's second recommended parameters:
  64 MiB, 3 passes, 4 lanes, 16-byte salt, 32-byte hash.
- `HashMinimum(key)` → weakest accepted parameters (19 MiB, t=1, p=1), for
  tests only.
- `Parse(list)` → `*Verifier`. The list is comma-separated, but PHC strings
  contain commas, so `splitList` only starts a new entry at a part beginning
  with `$`. Each entry must be `argon2id`, version 19, with only `m`, `t`,
  `p` parameters; it refuses memory < 19 MiB (OWASP minimum), `t`/`p` < 1,
  salts < 16 bytes and hashes < 16 bytes. An empty list is an error. Multiple
  hashes allow key rotation (add the new one before removing the old).
- `Verifier.Verify(key)` → false for short keys; otherwise recomputes
  Argon2id with each hash's parameters and compares with
  `subtle.ConstantTimeCompare`, checking **all** hashes rather than stopping
  at the first match. `Len()` returns the hash count.

### Token sealing: `Box` (`tokenkey.go`)

`Box` encrypts secrets saved in the store (bot tokens, RabbitMQ passwords)
with `TOKEN_KEY`.

- `NewTokenKey()` → 32 random bytes, unpadded base64url.
- `NewBox(key)` accepts 64 hex digits or base64 (raw/padded, URL/standard)
  decoding to exactly 32 bytes; empty or wrong-sized keys get errors that
  point to `dgw keygen`. It builds an AES-256-GCM AEAD and derives a MAC key
  as `HMAC-SHA256(TOKEN_KEY, "dgw mac key v1")`.
- `Seal(label, plain)` → `nonce || ciphertext`, with a random nonce and
  `label` (e.g. `"token:<app>"`) as additional data, so a ciphertext cannot
  be swapped for another label's.
- `Open(label, sealed)` reverses it; any failure reports that `TOKEN_KEY`
  differs from the one the secret was saved with.
- `MAC(label, data)` → `HMAC-SHA256(macKey, label || 0x00 || data)`, letting
  dgw processes that share `TOKEN_KEY` prove a request came from one of
  them.
