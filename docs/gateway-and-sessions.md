# Gateway and sessions

This document describes the Discord side of dgw: the four packages that hold
Gateway connections, turn events into AMQP messages and orchestrate shards for
one or many bots, standalone or in a cluster.

| Package | Role |
| --- | --- |
| `internal/session` | One Discord Gateway session for one shard: WebSocket, zstd-stream, heartbeats, resume, reconnects. |
| `internal/shard` | Connects a session to the broker: AMQP message building, confirmed-sequence tracking, zero-gap intent handovers and shard splits. |
| `internal/gateway` | Orchestration: standalone `Run`, the multi-bot manager (`RunBots`), cluster roles (`RunControl`, `RunWorker`, `RunREST`), identify limiting, resharding, health and metrics. |
| `internal/discord` | Minimal REST client for the few calls dgw makes for itself. |

## How the packages fit together

```
gateway.Run / gateway.RunWorker
  ├─ discord.Client          GET /gateway/bot, GET /applications/@me (through the REST proxy)
  ├─ fleet / remoteFleet     the set of running shards (control.Fleet + control.Commander)
  ├─ IdentifyLimiter         login spacing per max_concurrency bucket
  ├─ resharder               auto-doubling of the shard count
  ├─ saver                   periodic cache flush + resume-point save
  └─ shard.Shard (one per shard)
       ├─ session.Session    (one; two during a handover)
       ├─ tracker            confirmed sequence per session
       └─ Publisher          broker.Publisher (via countingPublisher)
```

Data flow for one event:

1. `session` reads a WebSocket message, decompresses it (zstd-stream), and parses
   only `op`, `s`, `t` and `d` with `parseEnvelope`. The `d` value stays the
   original bytes.
2. It pushes a `session.Event` onto an unbounded in-memory `queue`; a separate
   goroutine delivers events to `Config.Handler` in order.
3. `shard.Shard.handle` decides whether the event is published (handover/split
   comparison, initial `GUILD_CREATE` burst, member chunks), applies it to the
   guild cache, builds a `broker.Message` and publishes it.
4. When RabbitMQ confirms the message, `Message.Confirmed` marks the sequence done
   in the shard's `tracker`, advancing the **confirmed sequence**.
5. The `saver` (or the worker's `save`) flushes the cache, then saves each shard's
   `store.ShardState` with the confirmed sequence. A restart resumes from it and
   Discord replays anything not yet confirmed.

---

## `internal/session`

Files: `session.go`, `conn.go`, `envelope.go`, `queue.go`.

### Key types

- **`Config`** (`session.go`): `Token`, `GatewayURL`, `ShardID`, `ShardCount`
  (0 means 1), `Intents`, `NoCompression`, `Presence`, `PresenceFunc`,
  `Resume *ResumeState`, `ResumeSeq func() int64`, `WaitIdentify`,
  `WaitConnect`, `Handler func(Event)`, `OnState func(State)`,
  `MaxQueueBytes` (default 64 MB), `DrainTimeout` (10s), `MinBackoff`/`MaxBackoff`
  (1s/60s), `HelloTimeout` (20s), `ReadLimit` (128 MB), `Logger`.
- **`ResumeState`**: `SessionID`, `ResumeURL`, `Seq`, `Intents` (a resume cannot change intents).
- **`Event`**: one dispatch (op 0): `Name`, `Seq`, `Data` (sub-slice of `Raw`),
  `Raw` (whole payload), `GuildID`, `ChannelID`, `ID` (top-level routing IDs, 0 if
  absent), `SessionID`, `ReceivedAt`.
- **`State` / `StateKind`**: `StateReady`, `StateResumed`, `StateDisconnected`,
  `StateSessionLost`, passed to `OnState` from the read loop (must not block).
- **`CloseError`**: a Discord close code; `Fatal()` uses `FatalCode`.
- **`Session`**: created with `New(cfg)`, run with `Run(ctx)`.

### Constants and code classification

- `ShutdownCode = 4200`: close code used when stopping but staying resumable (any
  code other than 1000/1001 keeps the Discord session alive).
- `FatalCode(code)`: 4004, 4010, 4011, 4012, 4013, 4014 → do not reconnect;
  `Run` returns the `*CloseError`.
- `NewSessionCode(code)`: 4007, 4009 → the session is lost; next connection identifies.

### Public methods

- `Run(ctx) error`: connects and reconnects until `ctx` ends, `Close` is called, or
  a fatal close. On stop it closes the connection (with `ShutdownCode` unless
  `Close` chose another), waits up to `DrainTimeout` for the handler, returns nil.
- `Close(code int)`: stops with a code; `1000` ends the session on Discord's side.
- `Send(ctx, op, d)`: only opcode 3 (presence) or 8 (request guild members);
  returns `ErrNotConnected` if there is no live connection. Callers must respect
  Discord's 120 payloads/minute limit.
- `State() ResumeState`: `Seq` is the last *received* sequence (shards save their
  confirmed sequence instead).
- `QueuedBytes() int`.

### Custom WebSocket + zstd-stream transport (`conn.go`)

- `gatewayURL(base, zstdStream)` sets `v=10`, `encoding=json` and
  `compress=zstd-stream` (removed when `NoCompression`). A resume dials the saved
  `ResumeURL`.
- The socket is dialed with `github.com/coder/websocket` and
  `CompressionMode: websocket.CompressionDisabled` (permessage-deflate is off; zstd
  is done at the payload level). Dial timeout 30s; `SetReadLimit(cfg.ReadLimit)`.
- `payloadReader` returns one Gateway payload per `next()` call:
  - Without compression: one WebSocket message = one payload.
  - With zstd-stream: the whole connection is one zstd stream. `frameReader`
    concatenates WebSocket messages into an `io.Reader`, a single
    `zstd.Decoder` (`WithDecoderConcurrency(1)`, `WithDecoderMaxWindow(1<<27)`)
    decompresses it, and a `json.Decoder` reads one `json.RawMessage` at a time.
    WebSocket read errors are preserved in `frameReader.err` and surfaced instead
    of the zstd error.

### Zero-copy envelope parsing (`envelope.go`)

- `parseEnvelope(b)` returns an `envelope{Op, Seq, HasSeq, T, D}` without decoding
  `d`: `D` is a sub-slice of the payload, byte for byte.
- `eachMember(b, fn)` is a hand-written scanner that walks a JSON object's
  top-level members, passing raw key and value slices; nested values are skipped
  (`skipValue` tracks depth and strings), not parsed.
- `unquote` returns the string directly unless it contains a backslash, in which
  case it falls back to `json.Unmarshal`.
- `routingIDs(d)` reads top-level `guild_id`, `channel_id` and `id` as snowflakes
  (`snowflake` requires a quoted decimal string; otherwise 0).

### Connection lifecycle (`connect` / `wsConn.run`)

1. `WaitConnect` (if set) gates every connection (in a cluster: a valid lease).
2. For a new login (no `SessionID`), `WaitIdentify(ctx, shardID)` must grant a
   permit; its `done` is called exactly once (via `sync.OnceFunc`) right after the
   identify is sent, or when the attempt fails before that.
3. Wait for Hello (op 10) within `HelloTimeout`, read `heartbeat_interval`, start
   the heartbeat goroutine.
4. Resume (op 6, `token`, `session_id`, `seq`) using `ResumeSeq()` if set (the
   shard passes its confirmed sequence), else identify (op 2) with `token`,
   `intents`, `properties` (`os`, `browser: "dgw"`, `device: "dgw"`), `shard`, and
   `presence` (from `PresenceFunc` if non-nil, else `Presence`).
5. Read loop by opcode:
   - **0** dispatch: store `s`; on `READY` save `session_id`/`resume_gateway_url`,
     mark the connection live and emit `StateReady`; on `RESUMED` emit
     `StateResumed`. Every dispatch (including READY/RESUMED) is pushed to the
     queue.
   - **1** heartbeat request: beat immediately.
   - **7** reconnect → `errReconnect`.
   - **9** invalid session → `invalidSession{resumable: d == "true"}`.
   - **11** heartbeat ACK.

### Heartbeats and zombie detection

`wsConn.heartbeat` waits a random fraction of the interval for the first beat
(jitter), then beats every interval. If the previous beat was not ACKed, the
connection is a zombie: it is dropped **without a close frame** (`CloseNow`), so
the session stays resumable. A Discord op 1 triggers an immediate beat without the
ACK check. The beat payload is the last sequence, or `null` if none.

### Reconnect policy (`Session.loop`)

After each connection ends, `StateDisconnected` is emitted, then:

| Cause | Action |
| --- | --- |
| `stopError` (permit/lease denied, bad URL) | `Run` returns the wrapped error |
| Fatal close code | `Run` returns the `*CloseError` |
| 4007 / 4009 | `loseSession` (forget session, emit `StateSessionLost`) |
| Invalid session | wait `invalidSessionDelay` (1–5s random); lose the session if not resumable |
| `errBackpressure` | wait until the queue drains to `MaxQueueBytes/2` |

Unhealthy attempts (never reached READY/RESUMED) increase `failures`; the wait is
`backoff`: `MinBackoff << (failures-1)` capped at `MaxBackoff`, with full jitter in
the upper half. A healthy connection resets the counter.

### Event queue and backpressure (`queue.go`)

`queue` is an unbounded FIFO between the read loop and the handler that counts
`len(ev.Raw)` bytes. The read loop never blocks on it, so a slow handler cannot
delay heartbeat ACKs. If queued bytes exceed `MaxQueueBytes`, the connection is
closed resumably (`errBackpressure`) and reconnects after `waitBelow(MaxQueueBytes/2)`.
The slice is compacted when the head passes 1024 entries and half the slice.

---

## `internal/shard`

Files: `shard.go`, `tracker.go`, `fingerprint.go`, `split.go`.

### Key types

- **`Config`** (`shard.go`): `ID`, `Count`, `Token`, `GatewayURL`, `Intents`,
  `Names broker.Names`, `Publisher`, `WaitIdentify`, `Saved *store.ShardState`,
  `NextEpoch`, `SaveNew`, `QueueBytes` (default 8 MB, passed to
  `session.Config.MaxQueueBytes`), `Session` (test hook), `Logger`, handover
  timings (`BurstTimeout` 15s, `BufferWindow` 10s, `FingerprintWindow` 20s,
  `CompareWindow` 10s, `ContentHold` 2s), `OnHandover func(HandoverStep)`,
  `State State`, `OnChunk func(json.RawMessage) bool`.
- **`Publisher`** interface: `Publish(ctx, broker.Message) error`.
- **`State`** interface (guild cache): `Ready(shardID, count, data)`,
  `Apply(name, data, cache.Pos)`.
- **`Shard`**: runs the publishing session (`cur *line`) and, during a handover,
  a candidate. Internal types: `line` (one Discord session with its intents,
  session ID, resume URL, epoch, `tracker`, guild count), `handover`, `compare`,
  `held`, `buffered`.
- **`HandoverStep`**: `StepOpened`, `StepReady`, `StepSwitched`, `StepSaved`, `StepClosed`.
- **`Gap`**: body of an `events.gap` announcement.
- `ProtocolVersion = 1` (the `x-dgw-v` header). `ErrBusy` when a handover/split is
  already in progress.

### Public methods on `Shard`

`New(cfg)`, `Run(ctx)`, `Handover(ctx, intents)`, `Send(ctx, op, d)` (op 3
presence is also remembered and reused by every later identify through
`PresenceFunc`), `End()` (close with 1000), `Intents()`, `Unconfirmed()`,
`Confirmed()`, `Epoch()`, `Guilds()`, `Connected()`, `State() store.ShardState`,
`Done()`, `Pending()`, `ID()`, `Count()`.

`New` resumes `cfg.Saved` only if its shard ID and count match; otherwise it logs
in and remembers the lost session as `pendingGap`, announced after the next READY.

### Event → AMQP message (`Shard.message`)

- Exchange `Names.Events()`, routing key `broker.RoutingKey(name, broker.RouteEvent(...))`.
- Body: the `d` value byte for byte. `ContentType: application/json`, persistent.
- `MessageId`: `<sessionID>:<seq>`; `Type`: event name; `Timestamp`: `ReceivedAt`.
- Headers: `x-dgw-v`, `x-dgw-shard` (`"id/count"`), `x-dgw-pos`
  (`"<epoch>-<seq>"`), `x-dgw-received-ms`.

**Epochs.** `onReady` gives every new login a fresh epoch (`NextEpoch` from the
store, or the clock; if the store fails, `max(now, Epoch()+1)`), so positions of a
new session sort after everything the previous one published.

**Not published:**
- `READY` and `RESUMED` (skipped in the tracker; READY feeds `State.Ready`).
- The initial `GUILD_CREATE` burst: guild IDs from READY are kept in `initial`;
  their `GUILD_CREATE`s go to the cache only.
- `GUILD_MEMBERS_CHUNK`s for which `OnChunk` returns true (answers to commands dgw sent).

`Guilds()` counts guilds in READY plus joins (non-`unavailable` `GUILD_CREATE`
outside the burst) minus leaves (non-`unavailable` `GUILD_DELETE`).

**Gaps.** When the publishing session is lost (`StateSessionLost`), or a saved
session could not be resumed, `announceGap` publishes `events.gap` on
`Names.Status()` with a `Gap{V, Shard, ShardCount, SessionID, Seq, Reason, At}` body.

### Confirmed sequence tracking (`tracker.go`)

`tracker` computes the highest sequence such that every earlier event is either
confirmed by RabbitMQ or deliberately skipped.

- `add(seq)` appends a `trackedSeq` in arrival order and returns `done`, which is
  attached to `broker.Message.Confirmed`.
- `skip(seq)` = `add(seq)()` for events not published.
- `advance` moves `confirmed` forward over done entries at the front; it never
  goes backward, so replayed sequences after a resume are harmless.
- `Confirmed()` feeds `session.Config.ResumeSeq` and `ShardState.Seq`;
  `Pending()` is how many events still wait (used by planned moves).

If `Publish` fails the event stays unconfirmed, so a restart resumes before it and
Discord replays it.

### Zero-gap intent handover (`Shard.Handover`)

Changes a shard's intents without missing or duplicating events:

1. Open a second session (`ho.cand`) with the new intents (`StepOpened`).
2. The old session keeps publishing; fingerprints of what it published in the last
   `FingerprintWindow` go into an `fpSet` (`ho.old`).
3. Wait for the candidate's READY (`StepReady`) and its `GUILD_CREATE` burst (only
   if it has `GUILDS`), at most `BurstTimeout`. Burst events are skipped, not fed to
   the cache (their higher epoch would hide the old session's later changes).
4. Buffer the candidate's other events; `trimBuffer` drops ones older than
   `BufferWindow` that the old session has certainly handled (and anything past
   10 windows).
5. `switchOver`: the candidate becomes `cur`. `anchor` finds where the candidate's
   stream starts in the old session's history using a "certainly unique"
   fingerprint (`m:MESSAGE_CREATE:` or `i:`); buffered events whose fingerprint
   count does not exceed the old session's are dropped, the rest are published
   (`StepSwitched`). If no anchor is found, all buffered events are published.
6. `SaveNew` saves the new session (`StepSaved`); `Handover` returns.
7. For `CompareWindow` both sessions run under a `compare`: each fingerprint is
   published as many times as the session that saw it more often saw it (counts
   in both directions handle identical payloads). Then the old session is closed
   with 1000 (`StepClosed`).

**MESSAGE_CONTENT.** If the handover adds `MESSAGE_CONTENT` and drops nothing
(`compare.hold`), an old-session `MESSAGE_CREATE`/`MESSAGE_UPDATE` that arrives
first is held for `ContentHold`; if the new session's copy (with content) arrives
in time it is published instead, otherwise `release` publishes the held one late.
The comparison ends only when nothing is held.

**Failures.** If the candidate ends or loses its session before the switch,
`abort` closes it with 1000, the old session stays, and `Handover` returns the
error (a `*session.CloseError` for 4013/4014). If the old session ends, the
handover aborts too. A crash before the save leaves the old session saved.

### Event fingerprinting (`fingerprint.go`)

`fingerprint(name, data)` identifies one event across two sessions of the same shard:

- `MESSAGE_CREATE` / `MESSAGE_UPDATE`: `m:<name>:<id>:<edited_timestamp>` (content excluded; it depends on intents).
- `INTERACTION_CREATE`: `i:<id>`.
- Anything else: `h:` + the first 16 bytes of SHA-256 over name, a NUL byte and
  `canonical(data)` (JSON re-encoded with sorted keys, numbers kept exact via `UseNumber`).

Collisions are possible (e.g. a reaction added, removed, added), so comparisons
count occurrences. `fpSet` keeps counts within a time window, with `fpEntry.target`
recording the split successor an entry belongs to.

### Shard doubling: `Split` (`split.go`)

`NewSplit(old, lo, hi)` prepares successors of a running shard `p` of `N`:
`lo` = shard `p` of `2N`, `hi` = shard `p+N` of `2N`, both with the old shard's
intents and presence and no saved state. Run both, then call `Switch(ctx, save)`.

1. Successors log in; each is `pending`: it skips its burst and buffers only the
   last `BufferWindow` of other events (`handlePending`). Nothing is published or saved.
2. The old shard keeps publishing; `Split.published` records each fingerprint with
   its target successor (`target`: `(guildID >> 22) % 2N`; non-guild events go to shard 0).
3. When both are ready (`waitReady`), `Switch` locks all three shards, computes
   per-successor anchors, publishes each successor's buffered events the old shard
   had not, clears `pending`, and calls `save` with both successors' states.
4. For `CompareWindow` the three are compared like a handover (`sp.o`/`sp.n`
   counts); then `end` closes the old session with 1000 and closes `Closed()`.

If a successor fails first (or `ctx` ends), `abort` closes both successors and the
old shard carries on. `Split.mu` is held for every event of all three shards, so
the switch is atomic relative to event handling.

---

## `internal/gateway`

### Standalone runtime: `Run(ctx, Config)` (`gateway.go`)

`Config` covers the token, `APIURL`, `AMQPURL`, `Namespace` (default `dgw`),
`Intents`, `AllowedIntents`, `IntentPolicy`, `Shards` (override; disables
doubling), `AutoReshard`, `ReshardWarn` (default `DefaultReshardWarn = 1800`),
`ReshardCheck` (1m), `IdentifyInterval` (5s), `ShutdownTimeout` (10s), `Store`
(required), `SaveInterval` (250ms), `MaxPendingBytes`, `QueueBytes`, REST proxy
settings, `Broker`, `TokenRecheck` (5m), `NoCache`, `Redis`, plus private fields
the bot manager sets (`front`, `stopOnRejectedToken`, `leave`, `box`, `app`, `onApp`).

Startup sequence:

1. Take a writer epoch from the store; start the HTTP front (REST proxy) so dgw's own
   REST calls obey the same limits; build the bot's `discord.Client` over the proxy transport.
2. `gatewayBot`: `GET /gateway/bot`. While Discord answers 401 (not a local proxy
   error), stay up and not ready, rechecking every `TokenRecheck`.
3. `GET /applications/@me` → application ID; everything is stored under it.
4. Choose and load the guild cache (`cache.NewMemory`, `cache.NewRedis` or
   `cache.NewSelfOnly`); with the cache on, `GUILDS` is always requested.
5. `planLayout` picks the shard layout; stale sessions replaced by a split are deleted.
6. Create the `control.Server`, the `broker.Pool` publisher, the
   `IdentifyLimiter` (held until one interval after the previous run's last login,
   `lastLogin`), and a `shard.Shard` per slot in a `fleet`.
7. Run the `resharder`, the control server and the `saver` until `ctx` ends.

Shutdown: wait for publisher confirms (`pub.Close` within `ShutdownTimeout`), then
save the confirmed sequences. A refused session is returned as an error
(`errTokenRejected` for 4004 under the bot manager).

`watchBot` (bot manager only) stops the bot when the REST proxy stops being
healthy (Discord returned 401), or ends all sessions with 1000 when `leave` closes.

### Saving (`saver`)

`saver.save` reads each shard's `State()` first, then `cache.Flush`, then
`SaveShards` for changed states. Every event up to a resume point was applied to
the cache before being published, so the saved cache always covers the saved
resume point. If the cache flush fails, the old resume points are kept.

### Login budget (`loginBudget`)

Tracks `discord.SessionStartLimit` between reads of `GET /gateway/bot`; `spend`
decrements `Remaining` (warns under 100), `sent` records the identify time; both
save to the store key `login_budget` (`total`, `remaining`, `resetAt`,
`maxConcurrency`, `lastLogin`).

### Identify rate limiting (`limiter.go`)

`IdentifyLimiter` (`NewIdentifyLimiter(maxConcurrency, interval)`):

- One bucket per `shardID % maxConcurrency`, each a one-token channel.
- `Wait(ctx, shardID)` takes the bucket's token, then waits until `bucket.next`
  and the global `hold`. The returned `done` sets `next = now + interval + 5%` and
  releases the token. Because the session calls `done` only after the identify is
  sent, the interval is measured from when identifies reach Discord, not from when
  permits were handed out.
- `HoldUntil(last)` keeps every bucket closed until one interval (+5%) after a
  login whose bucket is unknown (from the previous run).

### Fleet (`fleet.go`)

`fleet` is the set of running shards keyed by ID (unique even mid-doubling). It
implements `control.Fleet` (`ShardIntents`, `Handover`) and `control.Commander`
(`ShardIDs`, `GuildShard`, `Send`).

- `slots`: a semaphore of `3 × max_concurrency` bounding handovers and splits in
  flight (each holds a second session and spends logins).
- `reshape sync.RWMutex`: held shared by intent handovers (`TryRLock`, otherwise
  `errReshaping`) and exclusively while doubling, so the two never overlap.
- `replace(old, lo, hi)` swaps a split's successors in; `active(sh)` decides whether
  a shard's failure should stop dgw; `ready()` returns connected/total for readiness.

### Auto-resharding and shard doubling (`reshard.go`)

- **`planLayout(recommended, configured, saved, log)`**: a configured count wins;
  otherwise the highest saved count wins over Discord's recommendation (with a
  warning). If saved sessions mix counts `N` and `2N` (a doubling interrupted by
  a restart), shard `p` of `N` is replaced by `p` and `p+N` of `2N` only when both
  successors were saved; the replaced `N` sessions are returned as `stale`.
- **`resharder.check`** (every `ReshardCheck`): computes each shard's guild count
  (max of `Shard.Guilds()` and the cache's guilds mapped by
  `(id >> 22) % count`), saves a `ShardInfo` to `KeyShardInfo` (`shards.info`), and
  decides to double when:
  1. the layout is mixed (finishing an interrupted doubling),
  2. a `DoubleRequest` exists in `KeyDoubleRequest` (`shards.double`) with
     `From == count` (from `dgw shards double` or a bot's reshard request via
     `RequestDouble` / `botReshard`), or
  3. a shard exceeds `RESHARD_AT` and `AutoReshard` is on and `SHARDS` is unset.

  Otherwise it warns at most once per hour (`warnEvery`).
- **`resharder.double`**: takes `fleet.reshape` exclusively; when starting a fresh
  doubling it checks the budget: `Remaining - 2×shards` must stay above
  `max(2×count, ceil(0.2×Total))` (`reserveShare`). It announces
  `shards.changed` (`ShardsChanged{Phase: "doubling"|"doubled"|"stopped"}`) on the
  status exchange, then splits every shard of the lowest count, bounded by
  `fleet.slot`. Each `split` retries `shard.NewSplit` while `ErrBusy`, runs the
  successors, `Switch`es (replacing them in the fleet and saving both states), and
  deletes the old session after `Split.Closed()`. Close codes 4010/4011 stop doubling
  until restart; other failures `postpone` with exponential backoff (1, 2, 4 … min, at most ~1h).

### Health, readiness and metrics (`health.go`, `rest.go`, `workerhealth.go`)

`status` holds what health checks read (`proxy`, cache, publisher pool, fleet).
`Readiness` fields: `ready`, `shardsReady` (`"n/m"`), `broker`, `token`,
`standby`, `bots` (per application ID).

- Per bot: ready when the token is valid, the publisher is connected, and every
  shard is connected (`total > 0`).
- `front.health` serves `GET /healthz`, `GET /readyz` (503 unless ready; combines
  all bots plus the manager's control connection) and `GET /metrics`.
- A worker's `serveHealth` serves the same paths on `WorkerConfig.Listen`; a worker
  with no shards is ready. A standby control process answers ready with `standby: true`.

Metrics:

| Name | Type | Labels |
| --- | --- | --- |
| `dgw_events_published_total` | counter | `app`, `type` |
| `dgw_event_latency_seconds` | histogram | `app`, `stage` (`queued`, `confirmed`) |
| `dgw_shard_connected` | gauge | `app`, `shard` |
| `dgw_shard_confirmed_seq` | gauge | `app`, `shard` |
| `dgw_broker_connected` | gauge | `app` |
| `dgw_broker_pending_bytes` | gauge | `app` |
| `dgw_token_valid` | gauge | `app` |
| `dgw_cache_guilds` | gauge | `app` |
| `dgw_rest_requests_total` | counter | `app`, `service`, `result` |
| `dgw_rest_token_checks_total` | counter | `result` |

`countingPublisher` wraps `broker.Publisher` to count events and observe latency
from `Publishing.Timestamp` (the event's `ReceivedAt`) at publish and at confirm.
The `collector` reads every bot's gauges at scrape time.

### HTTP front and state endpoints (`rest.go`, `state.go`)

`front` is the shared HTTP server. `pick` selects a bot by its REST secret
(`Authorization: Bot <secret>`, constant-time compare), or for routes that carry
their own token (`rest.OwnToken`) by webhook application ID. Each bot's `botHTTP`
mounts its `rest.Proxy` under `rest.Prefix` and `stateHandler` under
`StatePrefix = "/dgw/v1"`:

- `GET /dgw/v1/self`
- `GET /dgw/v1/guilds/{id}`
- `GET /dgw/v1/guilds?partition=p&partitions=n` (NDJSON; `partitions` 1–64 = `broker.Slots`)
- `GET /dgw/v1/ready?shard=p&shards=n` (NDJSON: a READY for the shard, then a GUILD_CREATE per available guild with `asOf`; `shards` 1–65535)

Errors use `{"code","message"}` with codes such as `NOT_READY`, `CACHE_OFF`,
`UNKNOWN_GUILD`, `CACHE_UNAVAILABLE`, `UNAUTHORIZED`, `BAD_REQUEST`. The bot's REST
secret is generated once and saved sealed (`generatedSecret`, key `rest.secret`).

### Multi-bot orchestration: `RunBots` (`bots.go`, `provision.go`)

`BotsConfig` runs every bot whose instance registers with a valid join key and a
token Discord accepts. The `manager` is a single event loop (`loop`) plus one
worker goroutine for slow jobs (`joinJob`, `cleanupJob`, `expireJob`).

- **Isolation**: `vhostProvisioner` (default; per-bot vhost `<ns>-<app>`, bootstrap
  vhost `BootstrapVhost(ns)`, needs the RabbitMQ management API) or
  `prefixProvisioner` (shared vhost).
- **Requests** arrive through `rpcConn` (control queue, 30s message TTL). `request`
  validates `bot.token` vs `bot.key`, refuses everything with
  `INSECURE_TRANSPORT` unless `AllowTokens`, and rate-limits wrong join keys
  (`joinLimiter`: 5 per reply address per minute, then refused for a minute; above 30
  failures a minute globally each reply waits 1s).
- **Join** (`join`): verify the join key, check the token
  (`GET /applications/@me`), create/repair the bot's broker user, save the token
  sealed (`bot.token`), and create or rotate the bot key (`dgwk_…`, `loadKeys`;
  rotated keys stay valid for `RotateGrace`).
- **Per bot** `start` runs `Run` (or the cluster `runner`) with
  `stopOnRejectedToken` and a `leave` channel; requests are forwarded to the bot's
  control server, and unanswered ones are settled when the runtime exits.
- **Lifecycle**: a failed runtime restarts with backoff (`RetryMin` doubling to
  `RetryMax`); a rejected token marks the bot invalid; a bot with no live instance
  or a rejected token for `BotTTL` (24h) leaves: sessions end with 1000, then its
  queues, users, vhost and stored state are deleted.

### Cluster mode

Three roles share PostgreSQL (`store.Cluster`) and an internal RabbitMQ bus
(`cluster.Bus`).

#### Control: `RunControl(ctx, ControlConfig)` (`clustercontrol.go`)

- Active only while it holds the `control` lease (`cluster.RunActive`); otherwise
  it serves standby health.
- Runs `RunBots` with `runner = cc.runBot` (control side only) and
  `checkToken = restRoleTokenCheck` (token checks go through the rest role).
- `runBot` reaches Discord through the rest role with the bot's REST secret
  (`viaRESTRole` retries until the rest role answers), plans the layout with
  `planLayout`, saves `cluster.BotInfo` (`GatewayURL`, `Shards`, `Intents`), runs
  the bot's `control.Server` over a `remoteFleet`, and runs a `clusterResharder`.
- `handle` answers workers:
  - `TypePermit`: waits on the bot's `IdentifyLimiter`, spends budget, returns a
    permit ID; `TypeIdentified` releases it (auto-released after 30s).
  - `TypeChunk`: forwards member chunks to `control.Server.OnChunk`.
  - `TypeShardFailed`: logs; code 4004 marks the token rejected.
- `assign` (every `AssignInterval`): live workers are those that reported within
  `WorkerTimeout` (with a grace period after the database comes back; workers
  silent >10 min are deleted). Unassigned shards go to `pickWorker` (least loaded
  with room); one shard per bot per round moves from the busiest to the idlest
  worker while they differ by more than one (not while doubling). It warns when the
  remaining workers could not absorb the largest worker's shards.
- `remoteFleet` implements `control.Fleet`/`control.Commander` by calling workers
  over the bus (`TypeShards`, `TypeHandover`, `TypeSend`); `refresh` queries every
  2s for readiness. Its `layout` maps shard ID → count (two counts mid-doubling).

#### Worker: `RunWorker(ctx, WorkerConfig)` (`worker.go`)

- Reports itself (`SaveWorker`, every `Heartbeat` 5s) with its `Capacity` (`WORKER_CAPACITY`, default 32).
- `reconcile` (every `Poll` 1s): starts assigned shards not running here (unless in
  `FailBackoff`), and stops shards assigned elsewhere as a **planned move**.
- `start` acquires the shard lease (`store.ShardLease(app, count, id)`), loads the
  bot runtime (`botLocked`: sealed token, endpoint via `BotEndpoint`, Redis cache —
  required in a cluster unless `CACHE=off`), fences the cache with the lease epoch,
  loads the saved session, and runs a `shard.Shard` whose session uses
  `WaitConnect = lease.WaitValid` and whose `WaitIdentify` is `permit` (asks control).
  `SaveNew` refuses to save without a valid lease.
- `renew` (every `LeaseRenew`): a lease lost to another worker stops the shard at
  once without saving (`lost`).
- `save` (every `SaveInterval`): flush the cache, then save changed shard states,
  as in standalone mode.
- `run` cleanup depends on why the shard stopped: planned (wait up to
  `ShutdownTimeout` for `Unconfirmed() == 0`, flush, save, release), lost, ended
  (delete the session), replaced by a split (delete the old session), successor
  that never took over (nothing saved), or a failure (notify control with
  `TypeShardFailed` and back off).
- On shutdown every shard is a planned move; leases are renewed until all are
  saved and released, so other workers resume without a login.

#### Worker split (`workersplit.go`)

`worker.split` handles `cluster.TypeSplit` (within `splitTimeout = 10m`): acquire
leases for both successors, build them with `shard.NewSplit` (retrying while
`ErrBusy`), run them as `successor` shards, and `Switch` with a save callback that
checks all three leases, saves both states and marks the old shard `replaced`.
Afterwards the successors become cache writers with their own lease epochs, the
cache is flushed and their fences raised, and the old key is blocked here for an
hour. Unassigned successors keep running for `splitWindow = 2m` while control
assigns them.

#### Cluster resharding (`clusterreshard.go`)

`clusterResharder` mirrors `resharder` (same triggers, budget reserve, warnings,
backoff and `shards.changed` announcements) but splits each shard on the worker
that runs it via `cluster.TypeSplit`, at most `3 × max_concurrency` at a time. If
the reply is lost, `splitSaved` checks whether both successors were saved before
treating the split as failed. `clusterControl.splitAssigned` then replaces the old
assignment with the two successors on the same worker and updates the layout.

#### Rest role and token checks (`restrole.go`, `tokencheck.go`)

`RunREST` runs a rest process; only the `rest` lease holder talks to Discord, and a
standby forwards requests to it. Control checks joining bots' tokens through it:
`tokenCheckTransport` adds `X-Dgw-Token-Check` (an HMAC of the token under
`TOKEN_KEY`, `tokenProof`), and `tokenChecker.serve` verifies it, paces checks to
one per 200ms, and relays Discord's `GET /applications/@me` answer.

---

## `internal/discord`

File: `client.go`. A minimal client for dgw's own REST calls; bots' calls go
through the REST proxy.

- `DefaultAPIURL = "https://discord.com/api/v10"`, `UserAgent = "DiscordBot (dgw, 0.1)"`.
- **`Client{BaseURL, Token, HTTP}`**: sends `Authorization: Bot <token>`; response
  bodies are read up to 1 MB; default HTTP timeout 30s.
- **`GatewayBot(ctx)`** → `GatewayBot{URL, Shards, SessionStartLimit}`;
  `MaxConcurrency` is clamped to at least 1.
- **`SessionStartLimit`**: `Total`, `Remaining`, `ResetAfter` (ms), `MaxConcurrency`.
- **`Application(ctx)`** → `Application{ID, Flags}`;
  `PrivilegedIntents()` maps the `FlagGateway*` application flags (including the
  `_LIMITED` variants) to `GUILD_PRESENCES` (1<<8), `GUILD_MEMBERS` (1<<1) and
  `MESSAGE_CONTENT` (1<<15).
- **`APIError{Status, Body, Local}`**: `Local` is true when dgw's REST proxy
  answered (`X-Dgw-Local: true`), so a local 401 is never mistaken for a rejected
  token (see `gateway.rejected`).
