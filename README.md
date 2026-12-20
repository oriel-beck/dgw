# dgw

`dgw` is an open-source, self-hosted Discord gateway service written in Go. It holds Discord Gateway sessions, publishes raw events to RabbitMQ, lets bot services register and change intents at runtime, and proxies Discord REST calls within rate limits.

The same binary scales from a single-process standalone setup for a small bot to a multi-node cluster for bots in millions of servers, and one deployment can serve multiple bots at once.

## Features

- **Dynamic intents:** Bot services register, change, and remove intents (including privileged intents) at runtime without restarting the gateway.
- **Zero-downtime bot deploys:** Events buffer in durable RabbitMQ queues while bot instances restart or redeploy.
- **Resumable sessions & zero-gap resharding:** Sessions resume across restarts, crashes, and worker moves; shard counts double without losing events.
- **Multi-bot by default:** Bots join by registering with their token and a join key, or later with the bot key. Each bot gets its own isolated RabbitMQ vhost/user, and leaves automatically after its last instance disconnects (`BOT_TTL`).
- **Centralized REST proxy:** Enforces Discord's global and per-route rate limits across all bot instances and shards.
- **Guild state cache:** Optional in-memory (SQLite-backed) or Redis/Valkey cache serving `GET /dgw/v1/guilds`, so bot instances don't need to handle initial `GUILD_CREATE` bursts. `GET /dgw/v1/ready` gives a framework its start-up state (READY and GUILD_CREATE payloads).
- **Language-agnostic protocol:** Versioned JSON Schema & OpenAPI contract in [`spec/`](spec/README.md), with protocol cores for TypeScript, Go, Python and Rust in [`core/`](core/) and framework wrappers (discord.js, discord.py, discordgo, disgo) in [`wrappers/`](wrappers/).

---

## Quick Start (Standalone)

Run `dgw` and RabbitMQ locally with Docker Compose:

```sh
# 1. Build the dgw image
docker compose -f deploy/compose.yaml build dgw

# 2. Generate a join key, JOIN_KEY_HASH, and TOKEN_KEY
docker run --rm dgw:local keygen

# 3. Create deploy/.env and paste JOIN_KEY_HASH and TOKEN_KEY
cp deploy/.env.example deploy/.env

# 4. Start RabbitMQ and dgw
docker compose -f deploy/compose.yaml up -d
```

### Connecting a bot

Bots connect to the bootstrap vhost first. Print its address and password:

```sh
docker compose -f deploy/compose.yaml exec dgw dgw join-info
```

A bot registers with its `DISCORD_TOKEN` and the `JOIN_KEY` printed by `keygen`, or with `DGW_BOT_KEY`. On a token register, `dgw` seals the token with `TOKEN_KEY`, provisions an isolated RabbitMQ vhost and user if needed, starts its Discord shards, and returns a `botKey`. The client uses that key for later requests in the same process, so you can keep starting instances with the token and join key.

To keep the Discord token off later instances, start them with `DGW_BOT_KEY` instead (print it anytime with `docker compose -f deploy/compose.yaml exec dgw dgw bot-key`).

See [`examples/`](examples/) for minimal runnable bots using each framework wrapper (`discordjs/`, `discordpy/`, `discordgo/`, `disgo/`).

---

## Deployment Modes

`dgw` is a single binary with two deployment modes:

| | Standalone (`dgw all`) | Cluster (`dgw control`, `dgw gateway`, `dgw rest`) |
| --- | --- | --- |
| **Best for** | One server up to hundreds of thousands | Large bots or high-availability failover |
| **Dependencies** | RabbitMQ (with management plugin) | RabbitMQ, PostgreSQL, Redis or Valkey |
| **State store** | SQLite file (`SQLITE_PATH`, default `dgw.db`) or PostgreSQL | PostgreSQL (`DATABASE_URL`) |
| **Guild cache** | In-memory with store snapshot (`CACHE=memory`) | Redis/Valkey (`CACHE=redis`) or `CACHE=off` |
| **Failover** | Short gap on crash, then resume | Active/standby `control` & `rest`; multiple `gateway` workers |

### Cluster roles

- **`dgw control`** (2 replicas: 1 active, 1 standby) — Handles bot registrations, intent policies, shard assignment, and login permits.
- **`dgw gateway`** (scale horizontally) — Holds Discord Gateway WebSocket sessions and publishes events to RabbitMQ.
- **`dgw rest`** (2 replicas: 1 active, 1 standby) — Proxies Discord REST requests and serves `GET /dgw/v1/guilds`.

A reference cluster Compose stack is provided in [`deploy/compose.cluster.yaml`](deploy/compose.cluster.yaml):

```sh
docker compose -f deploy/compose.yaml build dgw
docker compose -f deploy/compose.cluster.yaml up -d
docker compose -f deploy/compose.cluster.yaml up -d --scale gateway=4
```

For performance benchmarks and hardware sizing, see [`docs/sizing.md`](docs/sizing.md).

---

## Architecture Overview

### RabbitMQ Contract

`dgw` owns all exchanges, queues, and bindings under a configurable namespace (`dgw` by default). Bot instances only send control requests and consume their assigned queues.

- **Exchanges:**
  - `dgw.events` (`topic`, durable) — Discord dispatch events. Routing key: `{EVENT}.{scope}.{slot}.{id}`, where `scope` is `guild`, `dm`, or `global`, and `slot` is `(id >> 22) % 64`.
  - `dgw.control` (`direct`, durable) — Control requests (`register`, `heartbeat`, `unregister`, `command`, `rotate_credentials`, `reshard`) using RabbitMQ direct reply-to.
  - `dgw.status` (`topic`, durable) — Lifecycle announcements (`intents.active`, `intents.blocked`, `intents.approval_needed`, `events.gap`, `shards.changed`).
- **Queues:**
  - `dgw.q.<service>.<n>` — 1 to 64 partitions per service. Supports `ordering: "guild"` (single active consumer per partition) or `ordering: "none"`.
  - `dgw.q.<service>.interactions` — Dedicated low-latency queue for interactions (2.5s TTL).
  - `dgw.q.<service>.i.<instanceId>` — Broadcast mode queue per instance.
- **Payloads:** The AMQP body is Discord's raw `d` payload, unchanged. Metadata travels in AMQP properties and headers (`message_id`, `type`, `x-dgw-v`, `x-dgw-shard`, `x-dgw-pos`, `x-dgw-received-ms`).

Full schemas and client lifecycle details are documented in [`spec/README.md`](spec/README.md).

### HTTP Endpoints

Served on `REST_LISTEN` (default `127.0.0.1:8833`):

- `/api/v10/*` — Discord REST proxy (`Authorization: Bot <restSecret>`).
- `GET /dgw/v1/self` — The bot's user and application.
- `GET /dgw/v1/guilds/{id}` — One cached guild.
- `GET /dgw/v1/guilds` — Cached guild state (supports `?partition=p&partitions=n`).
- `GET /dgw/v1/ready` — A shard's READY and GUILD_CREATE payloads, one per line (supports `?shard=p&shards=n`).
- `GET /healthz` — Liveness probe.
- `GET /readyz` — Readiness probe.
- `GET /metrics` — Prometheus metrics.

---

## CLI Reference

```text
dgw all                              Run all roles in one process (standalone)
dgw control | gateway | rest         Run a single role in cluster mode
dgw keygen [--own]                   Generate a join key, JOIN_KEY_HASH, and TOKEN_KEY
dgw join-info                        Print the bootstrap vhost, user, and password
dgw bot-key [--app ID]               Print a joined bot's key
dgw intents status [--app ID]        Show active/desired intents and pending approvals
dgw intents approve [--yes] [--app]  Approve a pending intent change
dgw shards status [--app ID]         Show shards and guild counts
dgw shards double [--yes] [--app]    Double the shard count without an event gap
dgw doctor                           Check settings, RabbitMQ, state and each bot; explain problems
dgw health                           Exit 0 if dgw on REST_LISTEN is ready
dgw version                          Print the version
```

---

## Configuration

All settings are read from environment variables. Standalone mode requires only `JOIN_KEY_HASH`, `TOKEN_KEY`, and `AMQP_URL`.

### Core & Security

| Variable | Default | Description |
| --- | --- | --- |
| `JOIN_KEY_HASH` | *(required for `all`, `control`)* | Comma-separated join key hashes from `dgw keygen`. |
| `TOKEN_KEY` | *(required)* | Key from `dgw keygen` used to encrypt stored bot tokens and passwords. |
| `AMQP_URL` | *(required)* | RabbitMQ AMQP URL (e.g. `amqp://dgw:dgw@rabbitmq:5672/`). |
| `NAMESPACE` | `dgw` | Prefix for exchanges, queues, and bindings. |
| `SQLITE_PATH` | `dgw.db` | SQLite database path (standalone mode). |
| `DATABASE_URL` | — | PostgreSQL URL (required in cluster mode; optional in standalone). |
| `DISCORD_API_URL` | Discord v10 | Override Discord API base URL (used for testing). |
| `BOT_TTL` | `24h` | Remove a bot after it has no live instances for this duration. |

### Cluster

| Variable | Default | Description |
| --- | --- | --- |
| `DGW_ID` | `<hostname>-<rand>` | Unique process identifier in a cluster. |
| `WORKER_CAPACITY` | `32` | Maximum shards assigned to a `gateway` worker. |
| `REST_ADVERTISE_URL` | from `REST_LISTEN` | URL other `rest` processes use to reach this instance. |

### Intents & Sharding

| Variable | Default | Description |
| --- | --- | --- |
| `INTENTS` | *(none)* | Baseline intents always requested (comma/space/`\|`-separated names or bitmask). |
| `ALLOWED_INTENTS` | *(all enabled)* | Maximum intents services are allowed to request. |
| `INTENT_POLICY` | `auto` | `auto` (apply immediately), `approve` (require `dgw intents approve`), or `locked`. |
| `SHARDS` | *(auto)* | Override initial shard count. |
| `AUTO_RESHARD` | `true` | Automatically double shards when a shard exceeds `RESHARD_AT` guilds. |
| `RESHARD_AT` | `1800` | Guild count threshold per shard (must be `< 2500`). |

### Broker & Isolation

| Variable | Default | Description |
| --- | --- | --- |
| `ISOLATION` | `vhost` | `vhost` (per-bot RabbitMQ vhost/user via management API) or `prefix` (shared vhost). |
| `RABBITMQ_ADMIN_URL` | derived from `AMQP_URL` | RabbitMQ management API URL (port `15672` / `15671`). |
| `BOOTSTRAP_PASSWORD` | *(auto-generated)* | Password for the `dgw-bootstrap` user. |
| `BROKER_PRIVATE` | `false` | Allow tokens and join keys over a non-TLS broker connection. Also allowed automatically for `amqps://`, loopback, private-address and single-label hosts. |
| `ALLOW_PLAINTEXT_TOKENS` | `false` | The same as `BROKER_PRIVATE`, for local development. |
| `QUEUE_TYPE` | `classic` | `classic` or `quorum` for service queues. |
| `SERVICE_TTL` | `24h` | Keep a service's queues this long after its last instance leaves. |
| `BOT_MAX_CONNECTIONS` | `100` | Per-bot RabbitMQ connection limit. |
| `BOT_MAX_CHANNELS` | `500` | Per-bot RabbitMQ channel limit. |
| `BOT_MAX_QUEUES` | `200` | Per-bot RabbitMQ queue limit. |

### REST Proxy, Cache & Logging

| Variable | Default | Description |
| --- | --- | --- |
| `REST_LISTEN` | `127.0.0.1:8833` | HTTP listen address for REST proxy, guild state, health, and metrics. |
| `REST_URL` | derived from `REST_LISTEN` | Base REST URL advertised to instances (required for `dgw control`). The default uses the bound address, or the host name when the listen address is unspecified. |
| `REST_GLOBAL_PER_SECOND` | `50` | Discord global REST rate limit per bot. |
| `REST_MAX_BODY_MB` | `100` | Maximum size of a single REST request body (MB). |
| `REST_MAX_TOTAL_BODY_MB` | `256` | Maximum combined size of in-flight REST request bodies (MB). |
| `CACHE` | `memory` (`redis` in cluster) | Guild state cache backend: `memory`, `redis`, or `off`. |
| `REDIS_URL` | — | Redis/Valkey URL (required when `CACHE=redis`). |
| `LOG_LEVEL` | `info` | Log level (`debug`, `info`, `warn`, `error`). |
| `LOG_FORMAT` | `text` | Log output format: `text` or `json`. |

---

## Clients

Each language has a **protocol core** in [`core/`](core/): it registers, heartbeats, consumes the assigned queues, skips duplicates, sends gateway commands, and reaches the REST proxy and `GET /dgw/v1/ready`. All four pass the same conformance suite ([`test/conformance`](test/conformance/)).

| Core | Package | Path |
| --- | --- | --- |
| TypeScript | `@dgw/client` (Node.js >= 22.18) | [`core/typescript`](core/typescript/README.md) |
| Go | `github.com/oriel-beck/dgw/core/go` | [`core/go`](core/go/) |
| Python | `dgw-client` (Python >= 3.11) | [`core/python`](core/python/) |
| Rust | `dgw-client` | [`core/rust`](core/rust/) |

**Wrappers** in [`wrappers/`](wrappers/) attach an existing framework to a core, so a bot keeps its framework code and gets its events from dgw instead of a Gateway WebSocket:

| Framework | Wrapper | Core |
| --- | --- | --- |
| discord.js | [`wrappers/discordjs`](wrappers/discordjs/) (`@dgw/discord.js`) | TypeScript |
| discord.py | [`wrappers/discordpy`](wrappers/discordpy/) (`dgw-discord-py`) | Python |
| discordgo | [`wrappers/discordgo`](wrappers/discordgo/) | Go |
| disgo | [`wrappers/disgo`](wrappers/disgo/) | Go |

With the TypeScript core directly:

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
```

Pass `token` and `joinKey` instead of `botKey` if you prefer to keep using the Discord token. The client uses the bot key from the register reply for later requests.

---

## Repository Layout

```text
cmd/dgw/            CLI entrypoint and admin subcommands
internal/
  broker/           RabbitMQ topology, publisher, routing keys
  cache/            Guild state cache (memory + SQLite snapshot, Redis/Valkey)
  cluster/          Cluster leases, control bus, worker coordination
  config/           Environment variable configuration
  control/          Registrations, intent policies, shard assignment
  discord/          Discord API client helpers
  gateway/          Gateway orchestrator, shard workers, resharding, health
  joinkey/          Join key hashing and token encryption (Box)
  rabbitadmin/      RabbitMQ management API client (vhost/user provisioning)
  rest/             Discord REST proxy and rate limiter
  session/          Custom Discord Gateway WebSocket client (zstd-stream)
  shard/            Shard handover, event fingerprinting, confirmed sequence
  store/            Store interface, SQLite and PostgreSQL implementations
  testutil/         Throwaway RabbitMQ, PostgreSQL and Valkey containers for tests
spec/               Protocol contract (JSON Schemas, OpenAPI, intents map, tests)
core/               Protocol cores: typescript/ (@dgw/client), go/, python/, rust/
wrappers/           Framework wrappers: discordjs/, discordpy/, discordgo/, disgo/
examples/           Minimal bot examples for each wrapper: discordjs/, discordpy/, discordgo/, disgo/
deploy/             Docker Compose files (standalone and cluster)
docs/               Code reference, testing and client guides, and sizing results
test/
  fakediscord/      Fake Discord Gateway & REST server for tests
  conformance/      Conformance runner and one adapter per core
  e2e/              End-to-end tests (Go + TypeScript fixtures + wrappers)
  discordjs/        discord.js loading GET /dgw/v1/ready
  load/             Load generator
```

---

## Development

Requirements: Go 1.27.5+, Docker (for testcontainers integration tests), and Node.js >= 22.18 (for the TypeScript core and e2e tests). Python and Rust are only needed for their cores' conformance tests, which skip without them.

```sh
# Format, vet, and run unit + fake-Discord + integration tests
gofmt -l .
go vet ./...
go test -race ./...

# TypeScript core checks
cd core/typescript
npm ci
npm run typecheck
npm test

# Go core and wrappers (separate modules)
(cd core/go && go vet ./...)
(cd wrappers/discordgo && go test -race ./...)
(cd wrappers/disgo && go test -race ./...)
```

## License

Apache License 2.0 — see [`LICENSE`](LICENSE).
