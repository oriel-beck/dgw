# Protocol Spec Validation & Testing Infrastructure

This document covers how `dgw` validates its implementation against [`spec/`](../spec/README.md), along with the fake Discord server (`test/fakediscord`), end-to-end test suite (`test/e2e`), and load generator (`test/load`).

## Protocol Spec (`spec/`)

`spec/` is the protocol contract; [`spec/README.md`](../spec/README.md) describes the client lifecycle, events, guild state, commands, REST, and versioning.

| File | Contents |
| --- | --- |
| `amqp.json` | Vhosts and users, cluster-internal names, exchanges (`{ns}.events`, `{ns}.control`, `{ns}.status`, `{ns}.s.{service}`), queues, routing keys (`{EVENT}.{scope}.{slot}.{id}`), slot formula `(id >> 22) % 64`, and message properties/`x-dgw-*` headers |
| `control/request.schema.json` | `register`, `heartbeat`, `unregister`, `command`, `rotate_credentials`, `reshard` |
| `control/reply.schema.json` | Control replies, including the `code` enum |
| `status.schema.json` | Status announcements: `intents.*`, `events.gap`, `shards.changed` |
| `errors.json` | Every error code with `where` (`control`, `rest`, `http`), HTTP status, and meaning |
| `http.openapi.json` | `/api/v10/{path}` (proxy), `/dgw/v1/self`, `/dgw/v1/guilds/{id}`, `/dgw/v1/guilds`, `/dgw/v1/ready`, `/healthz`, `/readyz`, `/metrics`; component schemas |
| `intents.json` | Intents (name, bit, privileged, events per scope) and `always` events |
| `testdata/guild-state.json` | Guild-state conformance fixture: `create`, `events`, `want` |

Schemas are JSON Schema 2020-12 with `$id`s under `https://github.com/oriel-beck/dgw/spec/`.

### `spec.go`

Package `spec` embeds `intents.json` and builds lookup tables at init:

- `Intent` (`Name`, `Bit`, `Privileged`, `Events` per `Scope`) and `Mask()`.
- `Scope`: `guild`, `dm`, `global`, and `AnyScope` (`*`).
- `Intents()`, `Known()`, `Privileged()`, `ByName`, `ParseNames` (case-insensitive), `Names(mask)`.
- `Required(event, scope)`: intents that enable an event (`0` = always sent); `Allowed(event, scope, intents)`; `Always(event)`; `KnownEvent(event)`.
- `Bindings(intents, events)`: sorted `(event, scope)` pairs a service receives. Always-sent and unknown events bind in every scope so new Discord events require no release.
- `Uncovered(intents, events)`: listed known events none of the intents deliver.

### `spectest` & Validation

`spec/spectest` validates Go output against the spec files:

- `Schema(ref)` compiles a schema (cached) by spec path, optionally with a JSON pointer such as `http.openapi.json#/components/schemas/Guild`. A custom loader maps `$id` URLs to files under `spec/`.
- `Validate(t, ref, data)` fails the test; `Check(ref, data)` returns an error and is goroutine-safe.
- `ErrorCodes(t)` reads `errors.json`; `ReadJSON(t, path, v)` decodes any spec file; `Dir()` returns the spec directory.

Where it is enforced:
- `spec/protocol_test.go`: compiles every schema, tests request acceptance/rejection tables, and runs `TestErrorCodes` to verify that `errors.json`, the reply schema `code` enum, non-test `internal/**/*.go` error codes, and `core/typescript/src/protocol.ts` `RejectCode` all match.
- Package tests in `internal/` validate control requests/replies, status announcements, HTTP bodies, and `amqp.json`.
- `test/e2e` hooks `control.Config.Observe` to validate every live request and reply against the control schemas.
- `spec/testdata/guild-state.json` is replayed by `internal/cache/memory_test.go`.

---

## Fake Discord (`test/fakediscord`)

An in-process fake Gateway and REST server built on `httptest`. Start it with `fakediscord.New(Config)` and call `Close()` when done. `URL()` is the REST base (`/api/v10`), `GatewayURL()` the WebSocket URL, and `ResumeURL()` the `resume_gateway_url` (`/resume`).

### `Config`

| Field | Default | Meaning |
| --- | --- | --- |
| `Token` | `fake-token` | Accepted bot token |
| `Shards` | `1` | Recommended by `GET /gateway/bot` |
| `MinShards` | `0` | Fewer shards on identify close with 4011 |
| `MaxConcurrency` | `1` | Identify buckets (`shardID % MaxConcurrency`) |
| `SessionStartTotal` | `1000` | Daily login budget |
| `IdentifyInterval` | `5s` | Minimum time between identifies per bucket |
| `HeartbeatInterval` | `41.25s` | Sent in Hello |
| `HeartbeatTimeout` | `1.5 × interval` | No heartbeat for this long closes with 4009 |
| `ResumeWindow` | `2m` | How long a disconnected session is resumable |
| `ReplayBuffer` | `100000` | Events kept per session for resume |
| `SendLimit` / `SendWindow` | `120` / `60s` | Client sends beyond this close with 4008 |
| `Privileged` / `NoPrivileged` | all privileged | Enabled privileged intents |
| `ExtraIntents` | `0` | Accepted bits beyond the spec's |
| `ApplicationID` / `BotUserID` | `1000` / `1001` | App and bot user IDs |
| `Latency` | — | Per-session delay applied to outgoing payloads, order kept |
| `Guilds` | — | `[]Guild{ID, Data, Unavailable, Members}` |
| `REST` | see below | `RESTConfig` |

### Gateway Behaviour

- Query: `v` must be 10 (else 4012), `encoding` json (else 4002); `compress=zstd-stream` enables a zstd stream (level 6, 256 KiB window).
- Opcodes: 1 heartbeat (acked with 11 unless disabled), 2 identify, 6 resume, 3/4/8/31/43 accepted after login (3 and 8 recorded as `Command`s; 8 answered with `GUILD_MEMBERS_CHUNK`s of 1000 members); unknown opcodes close with 4001; invalid JSON closes with 4002.
- Identify validates token (4004), intents (4013 unknown, 4014 disallowed privileged), shard (4010), `MinShards` (4011), and already authenticated (4005). Breaking `max_concurrency` gets opcode 9 (`false`). Exhausting the login budget resets the token and closes every connection with 4004.
- After `READY`, the session receives `GUILD_CREATE` for each available guild it owns (`(id >> 22) % shardCount`) if its intents allow.
- Resume replays buffered events after `seq` then sends `RESUMED`; fails with opcode 9 if invalid/expired/out-of-buffer, or 4007 if `seq` is ahead. Resuming on another connection closes the old one with 4000.
- Client close with 1000/1001 ends the session (`BadCloses`); other closes keep it resumable.
- `MESSAGE_CREATE`/`MESSAGE_UPDATE` in guilds blank `content`, `embeds`, `attachments`, `components`, and `poll` for sessions without `MESSAGE_CONTENT` (unless authored by or mentioning the bot).

### Driving It From Tests

- `Dispatch(Event{Name, GuildID, Scope, Data})` dispatches to every live or resumable session owning the shard whose intents allow the event (`spec.Allowed`); DM and global events go to shard 0.
- Fault injection: `Disconnect(id, code)` (`0` drops TCP), `SendReconnect`, `SendInvalidSession(id, resumable)`, `RequestHeartbeat`, `SetHeartbeatAck(id, false)`, `InvalidateSession`, `FailNextIdentify(code)`.
- Credentials & intents: `SetToken`, `SetTokenValid`, `SetPrivileged`, `SetAppPrivileged`, `SetRemaining`.
- Guild simulation (`guilds.go`): `SetChannel`, `DeleteChannel`, `SetRole`, `DeleteRole`, `SetThread`, `DeleteThread`, `UpdateGuild`, `AddGuild`; `Guild(id)` returns a deep copy as `GuildState`.
- Inspection: `Stats()`, `Sessions()`, `Commands()`, `Remaining()`, `RESTRequests()`, `RESTStats()`.

### REST & `Multi`

`GET /api/v10/gateway`, `GET /api/v10/gateway/bot`, and `GET /api/v10/applications/@me` are served directly. All other `/api/v10/` paths go through `serveREST`:
- Checks `Authorization: Bot <token>` (401 otherwise), except interaction callbacks and webhooks with a token.
- Applies failures from `FailNextREST(match, status)` first.
- Enforces `GlobalPerSecond` (default 50) and per-route buckets (`BucketLimit` per `BucketWindow`, default 5/s) with `X-RateLimit-*` headers and 429 bodies.
- `Multi` (`NewMulti(servers...)`, `Add`) serves several fake bots' REST APIs on one address, routing by bot token.

---

## Client Conformance (`test/conformance`)

`test/conformance` (package `main`, the `dgw-conformance` command) runs `dgw` in-process against `fakediscord` and RabbitMQ and drives a client adapter through eight scenarios: join, events, duplicates, partitions, resume, commands, rest-ratelimit and errors. It validates every control request and reply against `spec/`.

```sh
go run ./test/conformance --client "node test/conformance/typescript/conformance.mts"
```

An adapter is a program that reads `DGW_SCENARIO` (`listen`, `join-expect-error`, `commands`, `rest-ratelimit`) and `AMQP_URL`, `NAMESPACE`, `SERVICE`, `INTENTS`, `PARTITIONS`, `BOT_TOKEN`/`JOIN_KEY` or `BOT_KEY`, `LABEL`, `SINK_URL` and `PRINT_BOT_KEY`, and prints `ready <queues> <status>`, `botkey <key>` or `rejected <CODE>`. There is one per core:

| Test | Adapter | Needs (skips without) |
| --- | --- | --- |
| `TestConformanceTypeScript` | `typescript/conformance.mts` | Node.js, `npm ci` in `core/typescript` |
| `TestConformanceGo` | `go/` (its own module, built with `-race`) | — |
| `TestConformancePython` | `python/conformance.py` (`PYTHONPATH=core/python`) | `core/python/.venv` with `aio-pika` and `aiohttp` |
| `TestConformanceRust` | `rust/` (its own crate, path dependency on `core/rust`) | `cargo` |

`test/conformance/Dockerfile` bundles the runner and the TypeScript adapter into an image that runs the suite against any broker.

---

## End-to-End Tests (`test/e2e`)

Runs `dgw` in-process with RabbitMQ (testcontainers via `testutil.RunWithRabbit`), `fakediscord`, and real client subprocesses: the TypeScript core's fixtures in `test/e2e/fixtures/` and the wrappers' test bots. Skips without Docker, `node`, or `core/typescript/node_modules`.

### Harness (`e2e_test.go`)

- `startDGW` / `startDGWWith` / `startBots` generate a join key and token key, open a temp SQLite store, start `fakediscord` (500 ms heartbeat, 1 ms identify), and run `gateway.RunBots` in a fresh namespace (`e2e<N>`).
- `control.Config.Observe` validates every live request and reply against `spec/`.
- `env.start(...)` launches `fixtures/instance.mts`, which posts each event to an HTTP `sink` and acks only after the sink responds so handling order is recorded. Set `DGW_TEST_LOG` to print `dgw` logs.

### Scenarios

| Test | Checks |
| --- | --- |
| `TestSplitAndCopy` | Two instances of one service (4 partitions) split events with no overlap; a second service gets its own copy |
| `TestOfflineCatchUp` | Service catches up on missed events after `SIGTERM` and `SIGKILL` |
| `TestGuildOrderWithChurn` | Per-guild ordering holds across 8 partitions during instance churn |
| `TestNoDirectMessages` | `GUILD_MESSAGES` never receives DMs; `DIRECT_MESSAGES` receives only DMs |
| `TestNewIntentArrives` | Missing intent registers as `pending`, then events arrive once active |
| `TestClientJoins` (`join_test.go`) | Bad join key fails with `JOIN_KEY_INVALID`; first instance joins with token + join key; second uses bot key (rotation is covered by `internal/gateway`'s `TestRotateCredentials`) |
| `TestEchoBot` (`echo_test.go`) | `examples/echo/echo.ts` replies to `!echo` via the REST proxy |
| `TestRESTFloodOneChannel` (`rest_test.go`) | Four concurrent `fixtures/flood.mts` processes hit one channel with zero 429s at the fake |
| `TestServedStateFollowsChurn` (`state_test.go`) | While channels, roles, threads and names change, `GET /dgw/v1/guilds` per partition ends equal to the fake's state (member chunks to each caller are covered by `internal/gateway`'s `TestMemberRequestsGoToTheirCaller`) |
| `TestDiscordJSWrapper` (`discordjs_wrapper_test.go`) | `wrappers/discordjs/test/echo.mjs`: discord.js attached with `@dgw/discord.js` fills its caches from the ready stream and answers a message through the REST proxy. Needs `npm run build` in `wrappers/discordjs` |
| `TestDiscordPyWrapper` (`discordpy_wrapper_test.go`) | `wrappers/discordpy/test/echo.py`: the same with discord.py and `dgw_discord_py`. Needs `wrappers/discordpy/.venv` with `discord.py`, `aio-pika` and `aiohttp` |
| `TestDiscordJSLoadsReady` (`discordjs_test.go`) | discord.js (pinned in `test/discordjs`, installed with `npm ci` there) loads `GET /dgw/v1/ready` through its own packet handlers (`ready.mjs`): every guild, channel and role is in its caches, and the guilds are available. The client never logs in |

---

## Load Test (`test/load`)

Behind the `load` build tag; requires Docker:

```sh
go test -tags load -run TestLoad -v ./test/load -args -load.shards 200 -load.rate 20000
```

`TestLoad` builds `cmd/dgw` with `-tags dgwtest`, starts `fakediscord` with `shards × guilds` guilds (`MaxConcurrency` 16, `ReplayBuffer` 5000), and launches `dgw` as a subprocess (`dgw all` in `standalone` mode; `dgw rest`, `dgw control`, and a measured `dgw gateway` with PostgreSQL + Redis in `cluster` mode).

### Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `-load.mode` | `standalone` | `standalone` or `cluster` |
| `-load.shards` | `200` | Shard count |
| `-load.guilds` | `5` | Guilds per shard |
| `-load.rate` | `2000` | Target events/second |
| `-load.duration` | `60s` | Measurement window |
| `-load.mix` | `messages` | `messages`, `presence`, or `mixed` |
| `-load.cpus` | `0-3` | `taskset -c` for measured process |
| `-load.gomaxprocs` | `4` | `GOMAXPROCS` for measured process |
| `-load.rabbitcpus` | — | Pin RabbitMQ container (`docker update --cpuset-cpus`) |
| `-load.services` | `1` | 1 service or 2 (messages + presences) |
| `-load.out` | — | Append `Result` as a JSON line |
| `-load.pprof` | — | Serve pprof and write `heap.pprof` at the end |

### Metrics (`Result`)

- **Throughput:** `sent`, `received`, `received_per_sec` vs `target_per_sec` (fails if any event is lost).
- **End-to-end latency:** `p50_ms`, `p99_ms`, `max_ms`, plus `from_dgw_p50_ms` / `from_dgw_p99_ms` from `x-dgw-received-ms`.
- **dgw internal latency:** `queued_p99_ms`, `confirmed_p50_ms`, `confirmed_p99_ms` from `dgw_event_latency_seconds` on `/metrics`.
- **Resources:** `cpu_cores`, `rss_mb`, `peak_rss_mb` (from `/proc`), and `startup_sec`.

Measured numbers are recorded in [`sizing.md`](sizing.md).
