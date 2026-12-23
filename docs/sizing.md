# Sizing

Measured with the load generator (`test/load`) against the fake Discord
server, on 2026-12-19. These are results from one small machine, not
guarantees; rerun them on yours (see the end).

## Hardware and method

- **Machine:** a laptop, Intel Core i5-8365U (4 cores, 8 threads), 16 GB,
  Linux 6.8, Docker 29. Its CPU is capped at 70% of maximum performance
  and throttles when hot, and it ran other services during the tests, so
  a server will do better.
- **dgw:** the release build plus the test hooks (`-tags dgwtest`),
  pinned to 4 CPUs (`taskset -c 0-3`, one thread per core) with
  `GOMAXPROCS=4`. The fake server and the consumer ran on the other 4
  threads; RabbitMQ 4.4 (one container, classic queues) was not pinned.
- **Traffic:** generated on the fake server, spread over every shard. A
  message is a 600-byte `MESSAGE_CREATE`, a presence a 1.1 KB
  `PRESENCE_UPDATE` with two activities. Compression is zstd-stream with
  Discord's settings (level 6, 256 KiB window). The bot's instance
  consumes its own queue (two queues with two services).
- **Measured:** each run lasts 30 seconds after every shard is connected.
  CPU and memory are the dgw process's, from `/proc`. Latency is from
  `dgw_event_latency_seconds`: reading an event off the Gateway to handing
  it to the publisher (queued) and to RabbitMQ's confirm (confirmed);
  values are bucket upper bounds. No event was lost in any run.

## Results

| Mode | Shards | Traffic | Events/s | dgw CPU (cores) | Queued p99 | Confirmed p50 / p99 | Memory (RSS / peak) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| standalone | 1 | messages | 10 | 0.02 | ≤ 0.5 ms | ≤ 2.5 / 5 ms | 49 / 49 MB |
| standalone | 200 | messages | 5,000 | 0.98 | ≤ 0.5 ms | ≤ 1 / 25 ms | 283 / 493 MB |
| standalone | 200 | messages | 10,000 | 1.49 | ≤ 1 ms | ≤ 5 / 250 ms | 279 / 497 MB |
| standalone | 200 | presences | 10,000 | 1.60 | ≤ 5 ms | ≤ 5 / 2,500 ms | 298 / 575 MB |
| cluster worker | 200 | half each, 2 queues | 10,000 | 1.53 | ≤ 10 ms | ≤ 5 / 100 ms | 273 / 273 MB |
| standalone | 200 | messages | 15,000 | 1.64 | ≤ 10 ms | RabbitMQ behind (5 s) | 486 / 586 MB |
| standalone | 200 | messages | 20,000 | 1.59 | ≤ 10 ms | RabbitMQ behind (> 10 s) | 938 / 938 MB |
| standalone | 200 | half each, 2 queues | 20,000 | 1.82 | ≤ 25 ms | RabbitMQ behind (> 10 s) | 1,101 / 1,101 MB |
| cluster worker | 200 | half each, 2 queues | 20,000 | 1.53 | ≤ 500 ms | RabbitMQ behind (> 10 s) | 987 / 987 MB |
| standalone | 1,000 | messages | 2,000 | 0.96 | ≤ 0.5 ms | ≤ 2.5 / 10 ms | 636 / 636 MB |

**What limits it.** dgw itself used under 2 of its 4 cores at 20,000
events per second. On this machine RabbitMQ was the limit: above about
10,000 messages per second it fell behind (its container used 5 of the 8
threads), confirms took seconds, and the events waited in dgw's publisher,
which is why memory grows in those rows. They all arrived. Give RabbitMQ
its own cores, or its own machine, for more.

**Targets** (PLAN.md, milestone 12):

| Target | Result on this machine |
| --- | --- |
| One worker with 4 cores carries 200 shards and 20,000 events/s | dgw: yes, at about 1.6 cores. End to end: no, RabbitMQ on the same laptop kept up to about 10,000/s. |
| Under 50 ms added at p99 while RabbitMQ keeps up | Yes: under 1 ms to the publisher up to 10,000/s; under 25 ms to RabbitMQ's confirm at 5,000/s. |
| Standalone with one small server under 50 MB | Yes, just: 49 MB (one shard, five guilds). |

## Rules of thumb

- **Memory:** 49 MB with one shard; about 280 MB with 200 shards and
  640 MB with 1,000 at moderate traffic, so roughly 0.5 MB per shard
  (mostly the zstd window Discord's compression needs) plus Go's heap
  headroom. Add the guild cache, and what waits for RabbitMQ when it falls
  behind: up to 64 MB per 50 shards.
- **CPU:** about 0.1 core per 1,000 events per second, plus about 0.5 core
  for 200 shards' sessions and heartbeats (0.8 for 1,000).
- **RabbitMQ:** the first thing to give more room. dgw publishes a bot's
  events over one connection per 50 shards (up to 16), because one
  connection carried only about 10,000 messages per second here.
- **Shards per worker:** CPU and memory allow several hundred per 4-core,
  2 GB worker at Discord's usual rates. `WORKER_CAPACITY` defaults to 32;
  raise it to match.

## 2,000-shard cluster

Pending.

## Many small bots without RabbitMQ

`TRANSPORT=gateway`, one shard per bot, on the same laptop on 2026-12-23.
A few client connections stand for a bot host's processes, each with 250
bots. Every bot first gets 768 KB of messages, so its zstd buffers are as
full as after days of running; the guilds have 30 channels and 20 roles.
Latency is from the fake Discord to the client, on one machine.

| Bots | Guilds per bot | Compression | Events/s | CPU (cores) | p50 / p99 | Memory (RSS) | Per bot |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 10 | zstd | 1,000 | 0.89 | 0.7 / 3.5 ms | 677 MB | 0.68 MB |
| 1,000 | 10 | off | 1,000 | 0.91 | 0.7 / 2.9 ms | 380 MB | 0.38 MB |
| 5,000 | 3 | zstd | 2,000 | 1.74 | 0.6 / 16.4 ms | 2,516 MB (3,399 MB while idle, before a garbage collection) | 0.50 to 0.68 MB |

With 5,000 bots the fake server sent uncompressed zstd blocks, to have
room on the same machine; the decoder's buffers are the same size.

In the 5,000-bot run a client connection was killed for two seconds, and
later dgw itself (`SIGKILL`), both under traffic. Nothing was lost. The
client's 250 bots were back in 0.2 seconds. After dgw's kill all sessions
had resumed after 18 seconds, with no new logins, and 93 events came twice
(with the same id).

**Not measured yet:** the p99 with 5,000 bots missed the 10 ms target. The
session savers all woke at once in that run; they have been spread out
since, and at most 64 bots now start at once, but the run has not been
repeated. Nor has `COMPRESSION=off` with 5,000 bots.

## Rerunning

For many small bots (no Docker needed; start small, the fake server runs
on the same machine and needs about as much memory as dgw):

```sh
go test -tags load -run TestPlatform -v ./test/load -args \
  -load.bots 1000 -load.runners 4 -load.rate 1000 -load.duration 30s
```

`-load.nozstd` sets `COMPRESSION=off`, `-load.rawzstd` saves the fake
server's memory, `-load.kill=false` skips the two kills. For the rest:


```sh
go test -tags load -run TestLoad -v ./test/load -args \
  -load.shards 200 -load.rate 10000 -load.duration 30s -load.out results.jsonl
```

Flags: `-load.mode standalone|cluster`, `-load.mix messages|presence|mixed`,
`-load.services 1|2`, `-load.cpus` and `-load.gomaxprocs` (the measured
process), `-load.rabbitcpus` (pin RabbitMQ), `-load.pprof` (profile).
Run the test binary itself under `taskset` to keep it off dgw's CPUs. The
2,000-shard check:

```sh
go test -tags load -run TestCluster2000 -v -timeout 60m ./internal/gateway
```
