# Cluster, store and cache internals

This document describes three internal packages of dgw:

| Package | Files | Responsibility |
|---|---|---|
| `internal/store` | `store.go`, `sqlite.go`, `postgres.go`, `cluster.go`, `storetest/storetest.go` | Saved state behind one `Store` interface (SQLite in standalone mode, PostgreSQL in cluster mode), plus the cluster coordination state (`Cluster`: leases, workers, shard assignments) in PostgreSQL only. |
| `internal/cluster` | `bus.go`, `lease.go`, `messages.go` | Connects the processes of a cluster: leader leases with failover (`Lease`, `RunActive`) on top of `store.Cluster`, and a request/notify bus over RabbitMQ (`Bus`) with its message types. |
| `internal/cache` | `cache.go`, `memory.go`, `redis.go` | The guild state cache (guilds, channels, roles, active threads), applied from gateway events, ordered by event position, saved to the store (`Memory`) or to Redis/Valkey (`Redis`, `RedisSink`). |

The wire-level contract (exchange and queue names, message bodies) lives in
`spec/`; this document covers the Go implementation only.

## How they fit together

- **State selection** (`cmd/dgw/state.go`, `openState`): if `DATABASE_URL` is
  set, `store.OpenPostgres` is used; otherwise `store.OpenSQLite` on
  `SQLITE_PATH` (default `dgw.db`).
- **Per-application views**: every `Store` has an `App(appID)` method that
  returns a view scoped to one bot. The gateway calls `cfg.Store.App(appID)`
  after `GET /applications/@me` (`internal/gateway/gateway.go`).
- **Epochs**: `Store.NextEpoch` is one sequence shared by all processes and
  applications. Its values are used as session position epochs
  (`ShardState.Epoch`), as cache *writer epochs* (`CacheRow.Writer`) and,
  in PostgreSQL, as lease epochs (`leases.epoch` is drawn from the same
  `dgw_epoch` sequence).
- **Cluster mode**: `*store.Postgres` also implements `store.Cluster`.
  `cluster.RunActive` uses it to elect the active `control` and `rest`
  processes (`internal/gateway/clustercontrol.go`, `restrole.go`); workers
  take one `cluster.Lease` per shard named by `store.ShardLease`
  (`internal/gateway/worker.go`). Calls between control and workers travel
  over `cluster.Bus`.
- **Cache backend**: the gateway builds `cache.NewMemory(sink, writer, log)`
  where `sink` is the app's `Store` (standalone) or a `cache.RedisSink`
  (when Redis is configured); with Redis and caching enabled it uses
  `cache.NewRedis`. With `CACHE=off` it uses `cache.NewSelfOnly`.
- **Lease epoch as cache writer**: in a cluster, a worker's lease epoch on a
  shard becomes the writer epoch of that shard's guild rows
  (`Memory.SetShardWriter`), and `RedisSink.Fence` raises the per-shard
  fence so an old owner can no longer write.

---

## `internal/store`

### Data types (`internal/store/store.go`)

- **`ShardState`** – what a shard needs to resume: `ShardID`, `ShardCount`,
  `SessionID`, `ResumeURL`, `Seq` (the *confirmed* sequence: every event up to
  it is confirmed by RabbitMQ or deliberately skipped), `Intents` (a resume
  cannot change them), `Epoch` (epoch of the session's `x-dgw-pos`
  positions), `UpdatedAt`.
- **`Service`** – a registered service: `Name`, `Data` (JSON owned by the
  control package; the store only keeps it), `UpdatedAt`.
- **`CacheRow`** – one guild cache object: `Kind`, `GuildID`, `ID`, `Writer`
  (writer epoch), `Epoch`/`Seq` (position of the last event that changed it),
  `Data` (JSON). **`Data == nil` means delete**; a deleted guild
  (`Kind == CacheGuild`) deletes every row of the guild.
- Kind constants: `CacheGuild = "guild"`, `CacheChannel = "channel"`,
  `CacheRole = "role"`, `CacheThread = "thread"`, `CacheStatus = "status"`
  (`{"unavailable":true}` while a guild is in an outage, `ID` = guild ID; no
  row otherwise).

### The `Store` interface

| Method | Meaning |
|---|---|
| `LoadShards(ctx)` | Every saved shard session. |
| `SaveShards(ctx, states)` | One batch; replaces states with the same shard ID and count. |
| `DeleteShard(ctx, shardID, shardCount)` | Forget a shard session. |
| `NextEpoch(ctx)` | A number higher than every earlier result, shared by every process using the store. |
| `LoadServices` / `SaveService` / `DeleteService` | Registered services, ordered by name. |
| `LoadValue(ctx, key)` / `SaveValue(ctx, key, data)` | Small values (approvals, the login budget, …); `ok=false` if never saved. |
| `LoadCache(ctx)` / `SaveCache(ctx, rows)` | Guild cache rows; `SaveCache` writes in one batch, **in order**. |
| `App(appID)` | View scoped to one application. Shard sessions, services, values and cache rows are kept apart; `NextEpoch` is shared. Closing a view does nothing. |
| `Apps(ctx)` | Applications with saved state. |
| `DeleteApp(ctx, appID)` | Delete everything for an application in one transaction. |
| `Close()` | Close the store. |

**Writer-epoch rule** (both backends): a write or delete never replaces a
row with a *higher* writer epoch. Upserts use
`WHERE excluded.writer >= cache_objects.writer`; deletes use
`writer <= ?`. A process that lost its shards therefore cannot undo the
newer owner's writes.

### The `Cluster` interface (PostgreSQL only)

Times come from the database clock, so hosts with skewed clocks agree.

- `AcquireLease(ctx, name, holder, ttl, info) (Lease, bool, error)` – takes
  or renews a lease. Succeeds if the lease is free, expired or already
  `holder`'s. A new holder gets a new epoch from the `NextEpoch` sequence; a
  renewal keeps the epoch. `info` is stored with the lease.
- `ReleaseLease(ctx, name, holder)` – ends `holder`'s lease at once.
- `Leases(ctx, prefix)` – leases whose names start with `prefix`, `Valid` set
  for those not expired.
- `SaveWorker(ctx, id, capacity, info)` / `DeleteWorker(ctx, id)` /
  `Workers(ctx)` – gateway worker heartbeats; `Worker.Age` is the time since
  the last `SaveWorker`.
- `SaveAssignments(ctx, app, owners map[ShardKey]string)` – replaces the
  app's shard→worker assignments (while the shard count doubles, shards of
  both counts are assigned); `DeleteAssignments`, `Assignments`.

Types: `Lease{Name, Holder, Epoch, Left, Valid, Info}`,
`Worker{ID, Capacity, Info, Age}`, `ShardKey{Shard, Count}`,
`Assignment{App, Count, Shard, Worker}`.

Shard lease names (`internal/store/cluster.go`):
`ShardLeasePrefix(app)` = `"shard:<app>:"`, and
`ShardLease(app, count, id)` = `"shard:<app>:<count>:<id>"`.

### SQLite (`internal/store/sqlite.go`)

- **`SQLite`** struct: `db *sql.DB`, `app int64`, `root bool` (only the root
  view closes the file). `OpenSQLite(path)` returns the view of application 0.
- Opening creates the parent directory (`0o700`) and uses driver
  `modernc.org/sqlite` with pragmas `journal_mode(WAL)`, `synchronous(NORMAL)`,
  `busy_timeout(5000)`, `foreign_keys(ON)`; `SetMaxOpenConns(1)` (one writer).
  WAL + `NORMAL` survives a process crash; a power cut may lose the last
  fraction of a second (only a slightly older resume point).
- **Migrations**: `migrations[i]` moves schema version `i` → `i+1`, tracked
  in `PRAGMA user_version`. Each step runs in its own transaction. A file
  with a higher version than the binary knows fails (no downgrade).
  1. `shard_sessions` and `counters`.
  2. `services`.
  3. `kv`.
  4. `cache_objects` (PK `kind, id`) + index on `guild_id`.
  5. `ALTER TABLE cache_objects ADD COLUMN writer … DEFAULT 0`.
  6. Adds `app_id` to every table (rebuilds `shard_sessions`, `services`,
     `kv`, `cache_objects` with `app_id` in the primary key; index on
     `(app_id, guild_id)`). Old rows move to application 0, which no bot
     uses, so a bot logs in afresh once after the upgrade.
- `NextEpoch` upserts row `'epoch'` in `counters`: a new file starts at the
  current time in milliseconds, then `value + 1`, so epochs stay above those
  of a deleted earlier file.
- `Apps` unions `app_id` across the four tables and skips 0. `DeleteApp`
  deletes from all four in one transaction.
- `SaveCache` runs in one transaction with three prepared statements: upsert
  (`Data != nil`), delete-whole-guild (`Kind == CacheGuild`, by `guild_id`),
  or delete one object — each subject to the writer-epoch rule.

### PostgreSQL (`internal/store/postgres.go`, `cluster.go`)

- **`Postgres`** struct: `pool *pgxpool.Pool`, `app int64`, `root bool`.
  `OpenPostgres(ctx, url)` accepts a `postgres://` URL or key=value string.
  `Pool()` exposes the pool (tests and tools).
- **Migrations** (`migrate`): one transaction holding
  `pg_advisory_xact_lock(hashtext(current_schema() || '.dgw_schema'))`, so
  processes starting together migrate once. The version is in table
  `dgw_schema`; tables live in the first schema of the `search_path`.
  Downgrades are refused. `pgMigrations`:
  1. `shard_sessions`, `services`, `kv`, `cache_objects` (all keyed by
     `app_id`), index `cache_objects_guild`, and sequence `dgw_epoch` set to
     the current time in milliseconds.
  2. Cluster tables: `leases(name PK, holder, epoch, expires_ms, info)`,
     `workers(id PK, capacity, info, seen_ms)`,
     `shard_assignments(app_id, shard_count, shard_id, worker)`.
- `NextEpoch` = `nextval('dgw_epoch')`.
- Batched writes (`SaveShards`, `SaveCache`, `DeleteApp`) go through
  `sendTx`, which runs a `pgx.Batch` in one transaction.
- `DeleteApp` additionally deletes the app's `shard_assignments` and its
  shard leases (`starts_with(name, ShardLeasePrefix(app))`).
- **Lease SQL** (`AcquireLease`): an `INSERT … ON CONFLICT (name) DO UPDATE`
  that only updates `WHERE leases.holder = excluded.holder OR
  leases.expires_ms <= now`. The epoch is kept for the same holder, otherwise
  the freshly drawn `nextval('dgw_epoch')` is used. It returns
  `expires_ms - now` as `Left`; no row returned → `(Lease{}, false, nil)`.
  "Now" is `nowMS`, the database's `clock_timestamp()` in ms.

### Conformance suite (`internal/store/storetest/storetest.go`)

`storetest.Run(t, open)` runs subtests `shards`, `epochs`, `services`,
`values`, `cache`, `cache writers`, `applications`, then repeats all but
`applications` inside an application view (`App(718177658328055932)`).
`testApps` checks that applications' state is kept apart and the epoch
counter is shared.

---

## `internal/cluster`

### Leader leases and failover (`internal/cluster/lease.go`)

Constants: `LeaseTTL = 30s`, `LeaseRenew = 10s`. Error `ErrLost` – another
process holds the lease now.

**`Lease`** wraps one named lease for one holder
(`NewLease(st store.Cluster, name, holder, ttl, info)`):

- `Acquire(ctx)` calls `store.Cluster.AcquireLease`. On success it records
  the epoch and a local deadline `until = start + Left - ttl/10`, where
  `start` is taken *before* the request. The lease therefore ends locally
  before it ends in the database. If not granted: returns `ErrLost` if this
  process held it before (and marks it lost), otherwise `false, nil`. A
  database error leaves the state unchanged (the lease may still be valid).
- `Valid()` – held and `time.Now()` before `until`.
- `Lost()`, `Epoch()` (0 before first acquisition), `Name()`.
- `WaitValid(ctx)` – polls every 100 ms until valid; fails with `ErrLost`.
- `Release(ctx)` – drops the lease at once via `ReleaseLease` (planned move
  or shutdown).

**`RunActive(ctx, ActiveConfig, active func(ctx) error)`** – leader election
loop. `ActiveConfig{Store, Name ("control" or "rest"), Holder, Info, TTL,
Renew, Retry, Logger}`; `TTL`/`Renew` default to `LeaseTTL`/`LeaseRenew`,
`Retry` to 2 s.

1. **Standby**: try `Acquire` every `Retry`; log "standby" once.
2. **Active**: `holdActive` runs `active` with a cancellable context and:
   - renews every `Renew`; on `ErrLost` cancels `active` ("another process
     took the lease over");
   - checks `Valid()` every second; if the lease ran out (database
     unreachable too long) cancels `active`.
3. When `active` stops because the lease went, the process returns to
   standby. An error from `active` (or `ctx` ending) ends `RunActive`.
4. After each active period the lease is released (5 s timeout), so a
   standby takes over immediately rather than waiting for expiry.

Failover therefore happens either immediately (clean release) or once the
old holder's lease expires in the database (crash), with fencing by epoch:
a new holder always gets a new epoch.

### Cluster bus (`internal/cluster/bus.go`)

RPC and notifications between processes over RabbitMQ (in `AMQP_URL`'s
vhost).

- Names: `Exchange(ns)` = `"<ns>.cluster"` (direct, durable);
  `Queue(ns, id)` = `"<ns>.cluster.<id>"` (exclusive, auto-delete; gone with
  the process). `ControlKey = "control"` is the routing key the active
  control process serves.
- Errors: `ErrNotConnected`, `ErrNoServer` (the call was returned as
  unroutable — nobody serves the key), and `RemoteError{Message, CloseCode}`
  for errors from the callee; `RemoteError.Unwrap` yields a
  `*session.CloseError` when `CloseCode` is set.
- `Handler func(ctx, typ string, body json.RawMessage) (any, error)` answers
  calls and notifications (a notification's answer is dropped).
- `BusConfig{URL, Namespace, ID, Handler, Logger}`; `NewBus(cfg)`.

**Lifecycle**: `Run(ctx)` reconnects forever with jittered exponential
backoff (200 ms doubling, capped at 10 s, randomised to half–full). On
disconnect all pending calls fail with `ErrNotConnected`. `Ready()` closes on
the first connection; `Connected()` reports the current state. Each session
declares the exchange, its own queue bound by `ID`, consumes it, consumes
the direct reply-to pseudo-queue `amq.rabbitmq.reply-to`, and listens for
returned (unroutable) messages. Extra served keys are re-established on
reconnect.

**Serving extra keys**: `Serve(ctx, key)` consumes `Queue(ns, key)` on its
own channel. Because the queue is exclusive, `Serve` fails while another
process serves the key — the active control process uses this for
`ControlKey`. `StopServing(key)` deletes the queue and closes the channel.

**Calls**: `Call(ctx, key, typ, req, resp)` publishes JSON to the exchange
with routing key `key`, `Type = typ`, a correlation ID `"<ID>-<n>"`,
`ReplyTo = amq.rabbitmq.reply-to`, `Expiration = 30000` and `mandatory`
set (so unroutable calls return as `ErrNoServer`). The reply is an envelope
`{"ok": …}` or `{"error": RemoteError}`. It waits until the reply arrives
or `ctx` ends — callers must set a deadline.

**Notifications**: `Notify(ctx, key, typ, msg)` publishes without
`ReplyTo` and without `mandatory`; it is lost if nobody serves the key.

**Dispatch**: calls (with `ReplyTo`) run concurrently in goroutines, since
some wait long (a login permit); notifications run in order as received
(member chunks must stay ordered).

### Message types (`internal/cluster/messages.go`)

Control → worker (key = the worker's ID):

| Type constant | Value | Request → reply |
|---|---|---|
| `TypeShards` | `"shards"` | `AppRequest` → `ShardsReply{Shards map[int]ShardInfo}` (`ShardInfo{Count, Intents, Connected, Guilds}`; a split's successors are left out until they take over, and the old shard after) |
| `TypeHandover` | `"handover"` | `HandoverRequest{App, Shard, Count, Intents}` → nothing; change a shard's intents without a gap |
| `TypeSend` | `"send"` | `SendRequest{App, Shard, Count, Op, D}` → nothing; send a gateway opcode on a shard (chunks answering a dgw-nonce member request come back as `TypeChunk`) |
| `TypeEnd` | `"end"` | `AppRequest` → nothing; close the bot's sessions for good (code 1000) |
| `TypeSplit` | `"split"` | `ShardRequest{App, Shard, Count}` → nothing; replace shard p of N with p and p+N of 2N on the same worker, answering once the successors publish and are saved |

Worker → control (key `ControlKey`):

| Type constant | Value | Body |
|---|---|---|
| `TypePermit` | `"permit"` (call) | `PermitRequest{App, Shard}` → `PermitReply{ID, Retry}`: a login permit, or `Retry` to call again (calls are bounded) |
| `TypeIdentified` | `"identified"` (note) | `IdentifiedNote{ID}`: the permitted identify was sent (or abandoned) |
| `TypeChunk` | `"chunk"` (note) | `ChunkNote{App, Shard, Data}`: a `GUILD_MEMBERS_CHUNK` for a command control sent |
| `TypeShardFailed` | `"shard.failed"` (note) | `ShardFailedNote{App, Shard, Code, Message}`: a fatal close (e.g. 4004) |

`KeyBotInfo = "cluster.bot"` is a per-application stored value
(`Store.SaveValue`) written by control: `BotInfo{GatewayURL, Shards,
Intents}` — what workers need to run the bot's shards (`Intents` are the
desired intents for new logins).

---

## `internal/cache`

### Positions and the `Cache` interface (`internal/cache/cache.go`)

- **`Pos{Epoch, Seq}`** – an event's position (the `x-dgw-pos` header).
  `Less` orders by epoch, then seq. `String`/`MarshalJSON` write
  `"<epoch>-<seq>"`; `ParsePos`/`UnmarshalJSON` read it.
- **`Cache`** interface:
  - `Load(ctx)` – read saved state; call before the first `Apply`.
  - `Ready(shardID, count, data)` – record the bot user/application from
    `READY` and forget that shard's guilds that `READY` does not list.
  - `Apply(name, data, pos)` – apply an event at its position (events must
    come in publish order).
  - `Flush(ctx)` – save all changes in one batch; after it returns nil, a
    restart that resumes after those events finds them.
  - `Enabled()` – false with `CACHE=off` (only `Self` is kept).
  - `Guild(ctx, id)`, `GuildIDs(ctx, keep)`, `Self(ctx)` – reads.
- **`Entry{Pos, Data}`** and **`Guild{ID, Unavailable, AsOf, Guild,
  Channels, Roles, Threads}`** – the HTTP shape. `AsOf` is the position of
  the last event applied to the guild: **an object missing from the guild
  whose position is at most `AsOf` is gone.** This is how deletions are
  conveyed to clients; no tombstone records are stored.

The cache must survive a restart that resumes sessions, because Discord
sends no `GUILD_CREATE` burst after a resume.

### In-memory cache with snapshot (`internal/cache/memory.go`)

**`Memory`** is the standalone cache (also embedded in `Redis`): state in
memory, saved in batches by `Flush` to a **`Sink`**, read back by `Load`.
`Sink` = `LoadCache`, `SaveCache`, `LoadValue`, `SaveValue`; `store.Store`
is a `Sink`, as is `RedisSink`.

- Constructors: `NewMemory(st Sink, writer int64, log)` (`st` nil: never
  saved) and `NewSelfOnly(...)` (`off = true`: keeps only the bot user and
  application, leaves saved guild rows alone).
- Internal model: `guild{base object, unavailable bool, last Pos,
  channels/roles/threads map[uint64]object}`; `object{pos, writer, data,
  parent}` (`parent` = a thread's `parent_id`). `guild.touch(pos)` advances
  `last`.
- Dirty tracking: `dirtyGuilds` (whole guilds to rewrite or delete),
  `dirty map[key]bool` (single objects, `key{kind, guild, id}`) and
  `dirtySelf`.
- The self value (`{"user", "application"}` from `READY`) is saved under
  value key `keySelf = "cache.self"`.

**Load**: reads all rows (unless `off`) and the self value; rebuilds
guilds with `guild.add`. A guild whose base row is missing was half saved
and is dropped (its next `GUILD_CREATE` restores it).

**Ready**: stores the self value and deletes cached guilds that belong to
this shard (`(id >> 22) % count == shardID`) but are not in `READY`'s
guild list (the bot left them while no session was open).

**Event application** (`Apply`, no-op when `off`):

| Event(s) | Effect |
|---|---|
| `GUILD_CREATE` | Replace the guild: channels/roles/threads become their own objects; `members`, `presences`, `voice_states` (and the three lists) are removed from the base object (`guildParts`). Whole guild marked dirty. |
| `GUILD_UPDATE` | Merge fields into the base (keeps fields only `GUILD_CREATE` has); clears the outage status. |
| `GUILD_DELETE` | `unavailable: true` on a cached guild → mark outage (status row); otherwise delete the guild. |
| `CHANNEL_CREATE/UPDATE` | Set channel (DM channels without `guild_id` ignored). |
| `CHANNEL_DELETE` | Remove channel and its child threads. |
| `GUILD_ROLE_CREATE/UPDATE/DELETE` | Set/remove role. |
| `THREAD_CREATE/UPDATE` | Set thread; an archived thread is removed (only active threads are kept). |
| `THREAD_DELETE` | Remove thread. |
| `THREAD_LIST_SYNC` | Remove threads under the listed `channel_ids` (all if none), then set the listed threads. |
| `GUILD_EMOJIS_UPDATE`, `GUILD_STICKERS_UPDATE`, `GUILD_SOUNDBOARD_SOUNDS_UPDATE` | Replace the base field (`emojis`, `stickers`, `soundboard_sounds`). |
| `STAGE_INSTANCE_*`, `GUILD_SCHEDULED_EVENT_*`, `GUILD_SOUNDBOARD_SOUND_*` | Add/replace/remove an item in base list `stage_instances` / `guild_scheduled_events` (by `id`) / `soundboard_sounds` (by `sound_id`). |
| `GUILD_MEMBER_ADD/REMOVE` | Adjust `member_count` by ±1 (floored at 0), if present. |
| `CHANNEL_PINS_UPDATE` | Set `last_pin_timestamp` on the channel or thread. |

Events for guilds not cached yet are ignored (their `GUILD_CREATE` brings
them). Every change stamps the object with the event's `pos` and the
process's writer and touches the guild's `last`. Errors are logged
("cache: event not applied") rather than returned.

**Deletions and positions in `Flush`**: `Flush` swaps out the dirty sets,
builds `store.CacheRow`s and calls `Sink.SaveCache`, then `SaveValue` for
the self value. For a dirty guild it emits first a delete row
(`Kind = CacheGuild`, no data, which drops every row of the guild) and then,
if the guild still exists, its base, status and every object. For a single
dirty object that no longer exists it emits a delete row carrying the
**guild's `last` position** ("a delete happened by then"). Every row's
writer is set by `writerFor(guildID)`. On failure, everything is marked
dirty again for the next flush.

**Cluster helpers** (shard ownership):

- `SetShardWriter(shard, count, writer)` – rows of that shard's guilds carry
  `writer` (the lease epoch). `writerFor` picks the shard writer of the
  highest matching count (a split's successor beats the old shard), else
  the process writer.
- `DropShardWriter(shard, count)` – forget a writer but keep the guilds
  (a split's successors own them).
- `LoadShard(ctx, shard, count)` – replace the shard's guilds with saved
  state (uses `LoadGuilds` when the sink supports it, i.e. `RedisSink`).
- `ShardGuilds(shard, count)` – count of cached guilds of a shard.
- `ForgetShard(shard, count)` – drop the shard's guilds and pending
  changes from memory (flush first to keep them) and its writer.

### Redis / Valkey backend (`internal/cache/redis.go`)

**Key layout** (internal to dgw), all under
`RedisPrefix(app)` = `"dgw:{<app>}:1:"` — the braces are a Redis Cluster
hash tag so one script can touch several keys; `1` is the layout version
(`redisVersion`):

| Key | Type | Contents |
|---|---|---|
| `g:<guild>` | hash | `w` = highest writer epoch that wrote the guild; `l` = `"<epoch> <seq>"` of the last event; `g` = the guild; `u` = outage status; `c:<id>`, `r:<id>`, `t:<id>` = channels, roles, threads. Values are `"<writer> <epoch> <seq> <json>"`. |
| `guilds` | set | IDs of guilds that have a `g` field. |
| `f:<count>:<shard>` | string | Fence: lowest writer epoch allowed to write that shard's guilds. |
| `v:<name>` | string | Small values (`v:cache.self`). |

**`saveGuild` Lua script** applies one guild's rows atomically:

1. Refuse the whole batch (return `-1`) if the writer is below any of the
   guild's shard fences or below the guild's `w`. A higher writer raises `w`.
2. For each row (`op` = `set` | `del` | `drop`, field, epoch, seq, value):
   - `drop` deletes the hash, re-sets `w`, removes the guild from `guilds`.
   - For `set`/`del` from the same writer as `w`, an object never moves
     back in position: if the stored value has the same writer and a later
     position, the row is skipped.
   - `set` → `HSET` (and `SADD guilds` for `g`); `del` → `HDEL` (and `SREM`
     for `g`).
   - The guild's `l` is advanced to the highest row position seen (so a
     delete row carrying the guild's last position advances `AsOf`).

**`RedisSink`** (`NewRedisSink(rdb, app, log)`) implements `Sink`:

- `SaveCache` groups rows by guild (a new batch whenever the writer changes)
  and runs one `saveGuild` per batch in a single pipeline (`ExecMulti`).
  Refused batches are logged as a warning, not returned as errors.
- `SetShardCount(count)` / `SetShardCounts(counts...)` – shard counts used to
  pick fence keys (two while the count doubles). With none set, a never-set
  key `f:0:0` is used, so only the guild's own `w` is checked.
- `Fence(ctx, shardID, count, writer)` – `raiseFence` script sets the fence
  unless it is already higher. The process taking a shard over calls it
  before starting the shard.
- Reads: `GuildIDs` (`SMEMBERS guilds`, sorted), `LoadGuilds` (`HGETALL` in
  pipelined chunks of 500), `LoadCache` (= `LoadGuilds(nil)`), `Guild`
  (decodes one hash via `decodeGuild`, applying `l` as `AsOf`),
  `LoadValue`/`SaveValue` on `v:<key>`.

**`Redis`** (`NewRedis(rdb, app, writer, log)`) is the cluster `Cache`: it
embeds `*Memory` (events applied in memory, saved to Redis by `Flush`) but
serves `Guild`, `GuildIDs` and `Self` from Redis, so any process can serve
any guild and a process that takes over a shard finds its guilds there. A
change becomes visible to readers after the next `Flush`. It forwards
`SetShardCount`, `SetShardCounts` and `Fence` to its sink.

**`OpenRedis(url)`** parses `REDIS_URL` (`redis://`, `rediss://` for TLS,
extra addresses via `?addr=host:port`, which also discovers a Redis
Cluster) and disables client-side caching.

### Ordering and ownership summary

- **Position ordering**: every object carries the `Pos` of the event that
  last changed it; the guild carries `AsOf`/`l`. Clients merge by position;
  in Redis an object from the same writer never moves backwards.
- **Deletes**: objects are physically removed (SQL `DELETE`, Redis `HDEL`
  / `DEL`). A delete row carries the guild's last position, which advances
  `AsOf`; clients infer deletion from "missing and position ≤ `AsOf`".
- **Ownership fencing**: writer epochs (from `NextEpoch` or a shard lease
  epoch) prevent a process that lost its shards from overwriting a newer
  owner — via the `writer` comparisons in SQL and via `w` plus per-shard
  fences in Redis.
