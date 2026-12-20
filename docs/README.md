# dgw Documentation

Internal code documentation, client authoring guide, testing reference, and sizing notes for `dgw`.

## Code Reference

- **[Gateway, Sessions & Shards](gateway-and-sessions.md)** — `internal/session`, `internal/shard`, `internal/gateway`, and `internal/discord`: WebSocket + zstd-stream sessions, zero-copy envelope parsing, heartbeats & resume, shard handover & doubling, fleet orchestration, identify rate limiting, multi-bot & cluster worker modes, health, and metrics.
- **[Control Plane & Broker](control-and-broker.md)** — `internal/control`, `internal/broker`, `internal/rabbitadmin`, and `internal/joinkey`: AMQP RPC control loop, service registration & partition assignment, intent policies, RabbitMQ topology & routing keys, publisher pooling & confirms, vhost/user provisioning, and join key / `Box` encryption.
- **[Cluster, Store & Cache](cluster-store-and-cache.md)** — `internal/cluster`, `internal/store`, and `internal/cache`: leader leases & failover, internal cluster bus & messages, `Store` interface (SQLite & PostgreSQL migrations), and guild state caching (in-memory + snapshot, Redis/Valkey, position ordering, ownership fencing).
- **[REST Proxy, CLI & Configuration](rest-cli-and-config.md)** — `internal/rest`, `internal/config`, `cmd/dgw`, and `internal/gateway/tokencheck.go`: Discord REST proxy, route normalization & rate-limit buckets, global limiter, `X-Dgw-Local` & `X-Dgw-Token-Check` HMAC verification, environment configuration, CLI subcommands, and `dgwtest` build-tag hooks.
- **[Protocol Spec Validation & Testing](testing.md)** — `spec/` & `spectest`, `test/fakediscord`, `test/conformance`, `test/e2e`, and `test/load`: JSON Schema/OpenAPI conformance checks, fake Discord Gateway & REST server, client conformance suite, end-to-end harness, and load generator.

## Building & Using Clients

- **[Writing a Client](writing-a-client.md)** — Language-agnostic guide to building your own `dgw` client from [`spec/`](../spec/README.md).
- **[TypeScript Core (`@dgw/client`)](../core/typescript/README.md)** — The TypeScript protocol core. The Go, Python and Rust cores are in [`core/`](../core/), and the framework wrappers (discord.js, discord.py, discordgo, disgo) in [`wrappers/`](../wrappers/).

## Operations & Protocol

- **[Sizing & Benchmarks](sizing.md)** — Measured CPU, memory, and latency numbers across standalone and cluster runs, plus rules of thumb and rerunning instructions.
- **[Protocol Specification](../spec/README.md)** — The version 1 wire contract (AMQP topology, control schemas, status announcements, error codes, OpenAPI, intents map).
