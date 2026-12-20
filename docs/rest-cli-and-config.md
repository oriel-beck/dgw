# REST proxy, configuration and the `dgw` command

Code documentation for three packages:

| Package | Files | Role |
|---|---|---|
| `internal/rest` | `route.go`, `limits.go`, `proxy.go` | The Discord REST proxy: every REST call to Discord (from bot instances and from dgw itself) goes through it, so everything shares one view of the rate limits. |
| `internal/config` | `config.go` | Reads, validates and redacts dgw's settings from the environment. |
| `cmd/dgw` | `main.go`, `keygen.go`, `joininfo.go`, `botkey.go`, `intents.go`, `shards.go`, `doctor.go`, `health.go`, `state.go`, plus `crash_dgwtest.go`, `identify_dgwtest.go`, `pprof_dgwtest.go` | The `dgw` binary: runs a role (`all`, `control`, `gateway`, `rest`) or an operator subcommand. |

## How they fit together

1. `cmd/dgw` `run` (in `main.go`) handles the operator subcommands itself. For a
   role command it calls `config.LoadRole(role, os.LookupEnv)`, builds a
   `slog` logger, opens the store (`openState`) and the Redis/Valkey
   client when `CACHE=redis`, then hands off to `internal/gateway`
   (`RunBots`, `RunControl`, `RunWorker` or `RunREST`).
2. `internal/gateway` makes one `rest.Proxy` per bot
   (`newBotHTTP` in `internal/gateway/rest.go`). It builds a `rest.Config`
   from the bot's token, `config.Config.APIURL`, `RESTGlobalPerSecond`,
   `RESTMaxBody` and `RESTMaxTotalBody`, mounts the proxy at `rest.Prefix + "/"`,
   and starts `proxy.Run(ctx)`. The shared HTTP front picks the bot for a
   request by its secret, or with `rest.OwnToken` for paths that carry
   their own token.
3. dgw's own Discord calls go through the same limits through
   `Proxy.Transport()` (for example `internal/gateway/gateway.go` builds its
   `discord.Client` on it and calls `GatewayBot(rest.WithTokenCheck(ctx))`).

---

## `internal/rest`

### Public API

| Symbol | File | Description |
|---|---|---|
| `const Prefix = "/api/v10"` | `proxy.go` | The path the proxy serves, as Discord does. |
| `type Config` | `proxy.go` | Proxy settings (see below). |
| `type Proxy` | `proxy.go` | The proxy; implements `http.Handler`. |
| `type ServiceStats` | `proxy.go` | Per-service counters: `Requests`, `Local429`, `Retried429`, `Errors`, `Rejected`, `Dropped`. |
| `func New(cfg Config) (*Proxy, error)` | `proxy.go` | Applies defaults and validates `APIURL` (it must parse with a scheme and host; otherwise `"rest: bad API URL"`). |
| `func (p *Proxy) ServeHTTP(w, req)` | `proxy.go` | Serves Discord's paths below `Prefix` to instances. |
| `func (p *Proxy) Transport() http.RoundTripper` | `proxy.go` | Sends dgw's own requests through the proxy's limits with the bot token. |
| `func (p *Proxy) Run(ctx)` | `proxy.go` | Every minute, clears out bucket states that have not been used for 5 minutes, until `ctx` is done. |
| `func (p *Proxy) Healthy() bool` | `proxy.go` | `false` once Discord rejected the bot token. |
| `func (p *Proxy) Stats() map[string]ServiceStats` | `proxy.go` | A copy of the counters, keyed by `X-Dgw-Service` (`"unknown"` when absent, `"dgw"` for `Transport()` calls). |
| `func (p *Proxy) Authorized(auth string) bool` | `proxy.go` | Whether an `Authorization` header carries the secret. |
| `func (p *Proxy) SetSecret(secret string)` | `proxy.go` | Sets the secret instances must send. It is stored atomically, so it can change while the proxy runs. |
| `func WithTokenCheck(ctx) context.Context` | `proxy.go` | Marks a request that checks a rejected token again (see [Rejected bot token](#rejected-bot-token)). |
| `func OwnToken(method, path string) (ok bool, webhookID uint64)` | `route.go` | Whether a path (with or without `Prefix`) carries its own token. For `webhooks/...` paths it also returns the webhook ID, which for interaction follow-ups is the application ID. |

#### `rest.Config` fields and defaults (`New`)

| Field | Default | Meaning |
|---|---|---|
| `Token` | — | The bot token; only the proxy holds it. |
| `APIURL` | — (required) | Discord's API base, e.g. `https://discord.com/api/v10`; trailing `/` trimmed. |
| `Secret` | empty | What instances send as `Authorization: Bot <secret>`. If it is empty, instances are refused until `SetSecret` is called. |
| `GlobalPerSecond` | 50 | Discord's global limit for the bot. |
| `MaxBody` | 100 MB (`100 << 20`) | Cap on one request body. |
| `MaxTotalBody` | 256 MB (`256 << 20`) | Cap on all request bodies held at once. |
| `QueueTimeout` | 30s | The longest a request waits for its turn. |
| `InvalidLimit` / `InvalidWindow` | 8000 / 10 min | Invalid-request budget (Discord's limit is 10,000). |
| `UpstreamTimeout` | 30s | Timeout for one request to Discord (`http.Client.Timeout`). |
| `Transport` | `http.DefaultTransport` | Sends requests to Discord. |
| `Logger` | `slog.Default()` | Logged with `component=rest`. |

The upstream `http.Client` does not follow redirects: its `CheckRedirect`
returns `http.ErrUseLastResponse`.

### Route normalization (`route.go`)

`parseRoute(method, path)` turns a path below `Prefix` into an unexported
`route`:

| Field | Meaning |
|---|---|
| `key` | The method plus the path with IDs replaced by `:id`, except for the major parameter. Requests with the same key share a queue. It can contain a webhook token, so it is never logged. |
| `major` | The channel, guild or webhook ID. For webhooks it also includes the token, because Discord counts the token as part of the major parameter. |
| `log` | `key` with tokens replaced by `:token`, so it is safe to log. |
| `ownToken` | The path carries its own token (interaction callbacks, webhooks with a token). No bot token is sent and no secret is needed. |
| `callback` | An interaction callback. It is sent at once, without queueing. |

Rules, applied segment by segment:

- A segment right after a **leading** `channels`, `guilds` or `webhooks`
  (index 1) is the major parameter and stays literal in `key`.
- The segment at index 2 after `webhooks` (the webhook token) is added to
  `major` and shown as `:token` in `log`. It stays literal in `key`.
- The segment at index 2 after `interactions` (the interaction token)
  becomes `:token` in both `key` and `log`.
- Any other segment that `isID` accepts (an unsigned 64-bit decimal of at
  most 20 characters) becomes `:id`.
- `callback` = exactly 4 segments `interactions/<id>/<token>/callback`.
- `ownToken` = `callback`, or 3 or more segments starting with `webhooks`.

Examples:

| Request | `key` | `major` | flags |
|---|---|---|---|
| `GET /channels/1/messages/2` | `GET /channels/1/messages/:id` | `1` | — |
| `PATCH /guilds/5/members/6` | `PATCH /guilds/5/members/:id` | `5` | — |
| `POST /webhooks/7/tok` | `POST /webhooks/7/tok` (log: `/webhooks/7/:token`) | `7/tok` | `ownToken` |
| `POST /interactions/9/tok/callback` | `POST /interactions/:id/:token/callback` | — | `ownToken`, `callback` |

### Request flow (`Proxy.ServeHTTP`, `Proxy.do`)

`ServeHTTP` handles each request in this order:

1. Paths that are not below `Prefix + "/"` get a local **404**.
2. Unless the route is `ownToken`, the `Authorization` header must equal
   `"Bot " + secret`. The check uses `subtle.ConstantTimeCompare`, and an
   empty secret refuses everyone. A failure gets a local **401**, counted
   as `Rejected`.
3. The body is read in full through `http.MaxBytesReader(MaxBody)`. The
   whole body is buffered so the request can be retried. If it is too
   large, the reply is a local **413**.
4. The body size is added to an atomic total (`bodyBytes`). If that total
   goes over `MaxTotalBody`, the reply is a local **503** with
   `Retry-After: 1`. The size is subtracted again once the request is
   answered.
5. `do` sends the call (below). If the caller is gone (`errDropped`), no
   response is written.
6. Discord's response headers are copied **except** `X-RateLimit-*` and
   hop-by-hop headers, and then the status and body are copied.

`forwardHeaders` drops hop-by-hop headers, `Authorization`,
`Content-Length`, `Host` and every `X-Dgw-*` header before sending the
request upstream. `send` adds `Authorization: Bot <token>`, except on
`ownToken` routes. It sends with `context.WithoutCancel(ctx)`: once a
request has gone out, it is finished even if the caller leaves, because
its rate-limit headers still count.

`do(ctx, call)` checks and steps, in order:

1. **Invalid-request budget.** If the invalid count is already at
   `InvalidLimit`, the reply is a local **503** with
   `code: "INVALID_REQUEST_BUDGET"`.
2. **Bad token.** If the route is not `ownToken`, the token has been
   rejected, and the context is not marked with `WithTokenCheck`, the reply
   is a local **503** with `code: "BOT_TOKEN_INVALID"`.
3. **Per-route queue** (all routes except callbacks). `queue(r.key)` is a
   1-slot channel semaphore. Blocked senders are served in arrival order,
   so each route key (which includes the major parameter) has **one
   request in flight at a time**. Queues are reference-counted and
   deleted when no request is using them.
4. **Bucket reservation** (all routes except callbacks):
   `buckets.reserve` (see below).
5. **Global slot** (all routes except `ownToken` ones): `global.wait`.
6. If the caller has gone away by now, the reservations are released and
   the request is counted as `Dropped`.
7. `send`. A transport error gives a local **502** ("request to Discord
   failed"), or a local **504** if it was a timeout. Only the route's
   `log` form and whether it timed out are logged, never the error text,
   because that text can contain a URL with a token.
8. The response is handled:
   - **429**: the retry delay comes from the `Retry-After` header, or from
     the body's `retry_after` when that is greater than 0. The 429 counts
     as invalid unless `X-RateLimit-Scope` is `shared`. A global 429
     (header `X-RateLimit-Global: true` or body `global`) pauses the global
     limiter. A non-global 429 on a non-callback route blocks the route's
     bucket. The request is counted as `Retried429` and **retried in the
     loop**, unless the retry time falls after the queue deadline: then the
     caller gets a local 429. Callbacks sleep for the retry delay before
     retrying.
   - **401**: counts as invalid. On a bot-token route it marks the token
     bad and logs an error once.
   - **403**: counts as invalid.
   - **2xx** on a bot-token route clears the bad-token mark.
   - **5xx** counts as `Errors`. Every answered request counts as
     `Requests`.

The queue deadline is `arrived + QueueTimeout`. When a wait would pass it,
`timedOut` replies with a local **429**: body
`{"message": "...", "retry_after": <s>, "global": false}` and a
`Retry-After` header, with the delay at least 1 s. If the caller has
already left, the request is counted as `Dropped` instead.

### Local responses and `X-Dgw-Local`

`local(status, body, retryAfter)` builds every response the proxy answers
itself. Each one has `Content-Type: application/json` and
**`X-Dgw-Local: true`**, plus `Retry-After` (whole seconds, rounded up)
when a delay is given. Clients use the header to tell dgw's answers from
Discord's (`internal/discord/client.go` sets `APIError.Local` from it).

| Status | Cause | Body `code` |
|---|---|---|
| 401 | wrong or missing secret | `0` |
| 404 | path not below `/api/v10/` | `0` |
| 413 | body larger than `MaxBody` | `0` |
| 429 | waited longer than `QueueTimeout` | — (`retry_after`, `global`) |
| 502 | request to Discord failed | `0` |
| 504 | Discord did not answer in time | `0` |
| 503 | invalid-request budget used up | `"INVALID_REQUEST_BUDGET"` |
| 503 | bot token rejected | `"BOT_TOKEN_INVALID"` |
| 503 | `MaxTotalBody` exceeded (`Retry-After: 1`) | `0` |

The other components that serve these paths also set `X-Dgw-Local: true`
on their own local errors: the shared front's 401
(`internal/gateway/rest.go`), and the 503/502 replies of the standby rest
process and the token-check 403 (`internal/gateway/restrole.go`,
`internal/gateway/tokencheck.go`).

### Rate-limit bucket tracking (`limits.go`)

`buckets` holds two maps, both guarded by one mutex:

- `hashes`: route key → Discord's `X-RateLimit-Bucket` hash.
- `states`: state key → `*bucketState` (`limit`, `remaining`, `resetAt`,
  `inflight`, `lastUsed`). The state key is `"b:<hash>:<major>"` once the
  bucket hash is known, and `"r:<route key>"` before that.
  Routes that share a bucket hash and major parameter therefore share
  one state.

The methods:

- **`reserve(ctx, r, deadline)`**: creates the state with `limit = -1`
  (unknown) if needed. Once `resetAt` has passed it refills `remaining`
  to `limit`. If the limit is unknown or `remaining > 0`, it takes one
  request (`remaining--`, `inflight++`). Otherwise it sleeps until
  `resetAt`, or fails at once with that reset time if the reset falls
  after the deadline. While the limit is unknown, the per-route queue
  already lets only one request through at a time.
- **`update(r, st, h, now)`**: records the response headers that
  `parseHeaders` read (`X-RateLimit-Bucket`, `-Limit`, `-Remaining`,
  `-Reset-After`, `-Scope`, `-Global`, `Retry-After`). It decrements
  `inflight`. If a bucket hash came back, it maps the route to that hash
  and moves on to the bucket's state, then sets
  `remaining = max(0, Remaining − inflight)` (other requests may still be
  in flight) and `resetAt = now + Reset-After`. It is also called with
  empty headers to give back a reservation that was never sent.
- **`blockRoute(r, until)`**: after a 429, sets `remaining = 0` and moves
  `resetAt` out to `until`. If the limit is still unknown, it sets it to
  1, so one request is allowed after the wait.
- **`sweep(older)`**: called by `Run`. Deletes states that have no
  requests in flight and whose `lastUsed` and `resetAt` are both older
  than the cutoff.

### Global rate limiter (`limits.go`)

`global` allows at most `GlobalPerSecond` bot-token requests in any
one-second window, as Discord receives them. It has a fixed array of
`slots`, each holding the time the slot frees:

- **`wait(ctx, deadline)`** picks the slot that frees earliest. If that
  time, or `pausedU` if later, has passed, it marks the slot `inFlight`
  (a far-future sentinel) and returns its index. Otherwise it polls in
  steps of at most 50 ms, because a slot may free early when its response
  arrives. It returns `-1` if the deadline or `ctx` comes first.
- **`done(slot)`** sets the slot to free at *response time + 1 s*. A slot
  is held from the send until the response, and the response can never
  arrive before Discord received the request. So the next request on that
  slot cannot land in the same one-second window at Discord, whatever the
  network latency.
- **`release(slot)`** frees a slot that was reserved but never used.
- **`pause(until)`** delays every slot until `until`, after a global 429.

`ownToken` routes do not use the global limiter, and callbacks use neither
the queue nor the buckets.

### Invalid-request budget (`limits.go`)

`invalids` counts 401, 403 and non-`shared` 429 responses in one-second
slots over `InvalidWindow`. `count` and `add` first expire old slots.
Once the count reaches `InvalidLimit`, `do` answers every request locally
with 503 `INVALID_REQUEST_BUDGET` until old slots expire. This keeps the
bot's IP below Discord's ban threshold of 10,000 invalid requests in
10 minutes.

### Rejected bot token

A 401 on a bot-token route sets `badToken`. From then on `Healthy()`
returns `false`, and bot-token requests get 503 `BOT_TOKEN_INVALID`
without being sent. The exception is a request whose context comes from
`WithTokenCheck`: it is still sent to Discord. A 2xx on any bot-token
request clears the mark and logs "Discord accepted the bot token again".

### `Proxy.Transport()`

`transport.RoundTrip` accepts only URLs on the proxy's API host whose path
is below the API URL's path. Anything else gets
`"rest: request outside the Discord API"`. It reads the body, then runs
the request through `do` with service `"dgw"` and a freshly parsed route.
If the call is dropped, it returns `req.Context().Err()`.

### Request body size caps

| Cap | Config | Env (`internal/config`) | Response |
|---|---|---|---|
| Per request | `Config.MaxBody` | `REST_MAX_BODY_MB` (default 100) | 413, `X-Dgw-Local` |
| All bodies held | `Config.MaxTotalBody` | `REST_MAX_TOTAL_BODY_MB` (default 256) | 503, `Retry-After: 1` |

`config.LoadRole` refuses settings where the total cap is smaller than
the per-request cap.

---

## `X-Dgw-Token-Check` HMAC verification (`internal/gateway/tokencheck.go`)

This code is not in `internal/rest`, but it runs in front of the proxy in
cluster mode. Control checks a joining bot's token through the rest role,
so only the rest role ever talks to Discord.

- `const TokenCheckHeader = "X-Dgw-Token-Check"`.
- **Sender** (control): `restRoleTokenCheck(restURL, box, log)` builds a
  `discord.Client` whose `tokenCheckTransport` adds
  `X-Dgw-Token-Check: tokenProof(box, token)` to the request. The proof is
  `base64.RawURLEncoding(box.MAC("token-check", token))`, where `token` is
  the value after `Bot ` in `Authorization`.
- **Receiver** (the active rest process): `tokenChecker.serve` only
  handles `GET /api/v10/applications/@me` requests that carry the header.
  It decodes the proof and compares it with `hmac.Equal` against
  `box.MAC("token-check", token)`. A wrong proof is answered with
  **403** and `X-Dgw-Local: true` ("TOKEN_KEY differs between dgw
  processes?"). A valid check waits its turn (one every 200 ms, so a burst
  of bad tokens cannot use up the invalid-request budget), then calls
  Discord directly with the joining bot's token. Discord's status,
  `Content-Type` and up to 1 MB of its body are passed back to control.
- The Prometheus counter `dgw_rest_token_checks_total{result}` counts the
  results: `ok`, `rejected`, `error`, `bad_proof`.

---

## `internal/config`

### Public API (`config.go`)

| Symbol | Description |
|---|---|
| `type Config` | Every setting (fields listed in the table below). |
| `func (c Config) LogValue() slog.Value` | Implements `slog.LogValuer`, so `log.Info(..., "config", cfg)` is safe. URLs go through `RedactURL`. Intents are logged as names, the join key hashes only as a count (`join_key_hashes`), and the bootstrap password only as `bootstrap_password_set`. `TOKEN_KEY` (`Box`) is never logged. |
| `func RedactURL(u string) string` | Replaces the password in `scheme://user:pass@host` with `***`. Strings without `://` and `@`, or without a password, are returned unchanged. |
| `const RoleAll, RoleControl, RoleGateway, RoleRest` | `"all"`, `"control"`, `"gateway"`, `"rest"`. |
| `func FromEnv() (Config, error)` | `Load(os.LookupEnv)`. |
| `func Load(lookup) (Config, error)` | `LoadRole(RoleAll, lookup)`. |
| `func LoadRole(role, lookup) (Config, error)` | Reads and validates. Each role requires only what it uses. |
| `func PrivateBroker(amqpURL string) bool` | True for `amqps://`, `localhost`, loopback or private IPs (RFC 1918 and ULA, via `ip.IsPrivate`), or host names without a dot (container or LAN names). |
| `func ParseIntents(s string) (uint64, error)` | Takes names (`spec.ParseNames`) and decimal bitfields, separated by `,`, spaces or `|`. Numbers may hold bits dgw does not know yet. |

### Loading and validation (`LoadRole`)

- Every value is trimmed. A value that is empty or only whitespace counts
  as unset and gets its default.
- Errors are **collected**, not returned one at a time, and then returned
  together with `errors.Join`. `cmd/dgw` prints them under
  `dgw: bad settings:` and exits with code 2.
- Any role other than `all` counts as a *cluster* role.
- The `positive` helper parses an int64 of at least 1. On error it
  records the error and uses the default.
- A set `DISCORD_TOKEN` or `DISCORD_TOKEN_FILE` is an **error**: dgw no
  longer reads tokens from its own settings, because bots join by
  registering.

### Environment variables

| Variable | Field | Default | Validation / notes |
|---|---|---|---|
| `AMQP_URL` | `AMQPURL` | — | Required for every role. |
| `NAMESPACE` | `Namespace` | `dgw` | Letters, digits, `-` and `_` only. |
| `DISCORD_API_URL` | `APIURL` | `discord.DefaultAPIURL` | |
| `JOIN_KEY_HASH` | `JoinKeys` (`*joinkey.Verifier`) | — | Required for `all` and `control`. Parsed with `joinkey.Parse` whenever it is set. Several hashes can be given, separated by commas, while a key is being replaced. |
| `TOKEN_KEY` | `Box` (`*joinkey.Box`) | — | Required for every role (`joinkey.NewBox`). |
| `ISOLATION` | `Isolation` | `vhost` | `vhost` or `prefix`. |
| `RABBITMQ_ADMIN_URL` | `AdminURL` | derived | Only read for `vhost`. Defaults to `adminURL(AMQP_URL)`: same host and login (`guest:guest` if none), `http` on port 15672, or `https` on 15671 for `amqps`. |
| `BOOTSTRAP_PASSWORD` | `BootstrapPassword` | empty | If empty, dgw generates one and saves it. |
| `BROKER_PRIVATE`, `ALLOW_PLAINTEXT_TOKENS` | → `AllowTokens` | `false` | Must be exactly `true` or `false`. `AllowTokens` = either of them, or `PrivateBroker(AMQP_URL)`. |
| `BOT_TTL` | `BotTTL` | `24h` | A positive duration. |
| `BOT_MAX_CONNECTIONS` / `_CHANNELS` / `_QUEUES` | `BotMax*` | 100 / 500 / 200 | positive |
| `INTENTS` | `Intents` | none | `ParseIntents`. |
| `ALLOWED_INTENTS` | `AllowedIntents` | 0 (= every normal intent plus the privileged ones enabled in the Developer Portal) | `ParseIntents`. |
| `INTENT_POLICY` | `IntentPolicy` | `auto` | `auto`, `approve` or `locked`. |
| `SHARDS` | `Shards` | 0 (unset) | positive if set |
| `AUTO_RESHARD` | `AutoReshard` | `true` | Exactly `true` or `false`. |
| `RESHARD_AT` | `ReshardAt` | 1800 | Positive, and below 2500 (Discord's limit of servers per shard). |
| `SQLITE_PATH` | `SQLitePath` | `dgw.db` | |
| `QUEUE_TYPE` | `QueueType` | `classic` | `classic` or `quorum`. |
| `SERVICE_TTL` | `ServiceTTL` | `24h` | A positive duration. |
| `LOG_LEVEL` | `LogLevel` | `info` | `slog.Level.UnmarshalText`. |
| `LOG_FORMAT` | `LogFormat` | `text` | `text` or `json`. |
| `DATABASE_URL` | `DatabaseURL` | — | Required for cluster roles; optional for `all` (used instead of SQLite). |
| `DGW_ID` | `ID` | `<hostname>-<6 random hex chars>` | Same character set as `NAMESPACE`. |
| `WORKER_CAPACITY` | `WorkerCapacity` | 32 | positive |
| `REST_LISTEN` | `RESTListen` | `127.0.0.1:8833` | |
| `REST_URL` | `RESTURL` | empty | **Required for `control`**. When it is empty in standalone mode, `internal/gateway` derives `http://<listen>/api/v10` from the bound address (the host name when the listen address is unspecified); `config` does not fill it in. |
| `REST_ADVERTISE_URL` | `RESTAdvertiseURL` | empty | How the other rest process reaches this one. |
| `REST_GLOBAL_PER_SECOND` | `RESTGlobalPerSecond` | 50 | positive |
| `REST_MAX_BODY_MB` | `RESTMaxBody` (bytes) | 100 MB | Positive; the value is in MB, stored as bytes (`<< 20`). |
| `REST_MAX_TOTAL_BODY_MB` | `RESTMaxTotalBody` (bytes) | 256 MB | Positive, and at least `REST_MAX_BODY_MB`. |
| `CACHE` | `Cache` | `memory` (`all`), `redis` (cluster) | `memory`, `redis` or `off`; `on` is read as `memory`. `memory` is refused in a cluster. |
| `REDIS_URL` | `RedisURL` | empty | Required when `CACHE=redis`. |

---

## `cmd/dgw`

### Dispatch (`main.go`)

`main` calls `run(os.Args[1:], os.Stdout, os.Stderr)` and exits with its
code. `intents`, `keygen`, `bot-key`, `join-info` and `shards` are matched
first, by their first argument, so they can take more arguments. Every
other command must be the only argument; otherwise `run` prints the usage
and returns 2. An unknown command also returns 2. `-h`, `--help` and
`help` print the usage to stdout and return 0. `version` prints
`dgw <version>`, where `version` is set with
`-ldflags "-X main.version=..."` and defaults to `"dev"`. The package-level
variable `stdin` (used for confirmations) can be replaced by tests.

Exit codes: **0** success, **1** runtime failure (store, Discord, a "no"
answer to a confirmation), **2** usage error or bad settings.

### Role commands: `all`, `control`, `gateway`, `rest`

1. `config.LoadRole(role, os.LookupEnv)`. On error, print
   `dgw: bad settings:` and the errors, and exit 2.
2. Log to stderr with `slog`, as text or JSON (`LOG_FORMAT`) at
   `LOG_LEVEL`, then log `"dgw starting"` with the redacted config.
3. Cancel on `SIGINT` or `SIGTERM` (`signal.NotifyContext`).
4. `openState(ctx, DATABASE_URL, SQLITE_PATH, false)`, then
   `cache.OpenRedis(REDIS_URL)` if `CACHE=redis` (the URL is redacted in
   errors).
5. Run the role:
   - `gateway` → `gateway.RunWorker(gateway.WorkerConfig{...})`
   - `rest` → `gateway.RunREST(gateway.RESTRoleConfig{...})`, with the
     REST limits and `APIURL`
   - `all` / `control` → `botsConfig` builds a `gateway.BotsConfig`: the
     per-bot `gateway.Config`, store, join keys, `Box`, isolation,
     bootstrap password, `AllowTokens`, `BotTTL` and `gateway.BotLimits`,
     plus a `rabbitadmin` client when `Isolation == gateway.IsolationVhost`
     (an error there exits 2). It then applies every `testHooks` function
     to `bcfg.Bot` and calls `gateway.RunControl` (control) or
     `gateway.RunBots` (all).
6. A non-`context.Canceled` error is logged and exits 1. Otherwise the
   command logs `"dgw stopped"` and exits 0.

### Operator subcommands

| Command | File | Behaviour |
|---|---|---|
| `keygen [--own]` | `keygen.go` (`runKeygen`) | Makes a join key with `joinkey.Generate` and prints it once. With `--own` it reads the key from stdin instead and does not echo it. Then prints `JOIN_KEY_HASH='<joinkey.Hash>'` and a new `TOKEN_KEY='<joinkey.NewTokenKey>'`, single-quoted because the hash contains `$` signs, and explains how to rotate keys with `JOIN_KEY_HASH='<new>,<old>'`. |
| `join-info` | `joininfo.go` (`runJoinInfo`) | Takes no arguments. Loads the full `config.FromEnv()`. With `ISOLATION=prefix` it explains that instances use `AMQP_URL`'s login and vhost (redacted). Otherwise it takes the password from `BOOTSTRAP_PASSWORD`, or loads the saved one (`gateway.KeyBootstrapPassword`) and opens it with `Box.Open(gateway.BootstrapPasswordLabel, ...)`. It prints the AMQP URL rewritten to vhost and user `gateway.BootstrapVhost(namespace)`, with that password. |
| `bot-key [--app ID]` | `botkey.go` (`runBotKey`) | Needs only `TOKEN_KEY` and the state. Loads `gateway.KeyBotKey` (JSON `{"key": ...}`), opens it with `Box.Open(gateway.BotKeyLabel(app), ...)` and prints the bot's key. Instances may register with this key, or again with the token and join key. |
| `intents status\|approve [--yes] [--app ID]` | `intents.go` (`runIntents`) | Prints each saved shard's intents (`names` also shows unknown bits as a number) and any pending change from `control.LoadPending`: what it adds, the resulting intents, its cost in logins against the remaining budget, and its estimated duration. `approve` asks `[y/N]` unless `--yes`/`-y` is given, then calls `control.Approve`; the running dgw starts the change within a second. `approve` with nothing pending exits 1. |
| `shards status\|double [--yes] [--app ID]` | `shards.go` (`runShards`) | Reads `gateway.KeyShardInfo` and prints the shard count, each shard's server count (sorted by shard ID), the busiest shard, the `RESHARD_AT` behaviour, and any doubling that is stopped, running, disabled or requested (`gateway.KeyDoubleRequest`). `double` prints the cost (2 × the shard count in logins), the remaining budget from `login_budget`, and an estimated duration of about 5 s per round of `max_concurrency` logins. It asks `[y/N]` unless `--yes` is given, then calls `gateway.RequestDouble(ctx, st, "operator")`. A `*gateway.ReshardRefusedError` prints its reason. |
| `doctor` | `doctor.go` (`runDoctor`), `internal/gateway/doctor.go` (`Diagnose`) | Read-only check, exit 0 when nothing failed (warnings may remain), 1 on a failure, 2 when the settings do not load. Checks, each printed as `ok`, `warn` or `FAIL` with a `fix:` line for the last two: the settings (a join key being replaced; plain AMQP to a public host, which refuses every registration; `ISOLATION=prefix`); AMQP_URL connects; with vhost isolation, RABBITMQ_ADMIN_URL's management API answers as an administrator; the state opens (a missing SQLite file is fine: dgw has not run here; a PostgreSQL state applies pending migrations, as dgw does at its start); and for each joined bot: its saved token opens with TOKEN_KEY, Discord accepts it (`GET /gateway/bot`), the privileged intents its saved sessions request are enabled on the application (`GET /applications/@me`; Discord refuses the rest with 4014), its login budget has room (warn below a tenth, fail at zero), and any intent change waiting for approval fits the remaining logins. It never logs in and never prints a token. |
| `health` | `health.go` (`runHealth`) | Sends `GET http://<REST_LISTEN>/readyz` with a 5 s timeout. The default address is `127.0.0.1:8833`, and an empty or unspecified host is replaced by `127.0.0.1`. Prints up to 4 KB of the body and exits 0 only on 200, which makes it suitable for container health checks. |
| `version` | `main.go` | Prints the version. |

Shared helpers:

- **`openBot(args, stderr)`** (`intents.go`): parses `--yes`/`-y` and
  `--app ID` (any other argument prints the usage and returns 2), opens
  the state with `stateFromEnv`, picks the bot with `pickApp`, and returns
  the per-app store `root.App(appID)` and a close function.
- **`pickApp`**: uses `--app` (a non-zero uint64), or the only app saved
  in the state. If there is no app, or more than one, it returns an error
  that lists the app IDs.
- **`openState(ctx, databaseURL, sqlitePath, mustExist)`** (`state.go`):
  opens PostgreSQL (`store.OpenPostgres`) when `DATABASE_URL` is set,
  otherwise SQLite (`store.OpenSQLite`, default `dgw.db`). With
  `mustExist`, a missing SQLite file is an error. `where` names the store
  for messages, with the password redacted.
- **`stateFromEnv`**: `openState` with the trimmed `DATABASE_URL` and
  `SQLITE_PATH` and `mustExist = true`. The read-only commands use it so
  they need no other settings.

### `dgwtest` build-tag hooks

Files with `//go:build dgwtest` are compiled only into test builds
(`go build -tags dgwtest`); release builds never include them. Each one
reads an environment variable in `init`, and does nothing when it is unset.

| File | Env var | Effect |
|---|---|---|
| `crash_dgwtest.go` | `DGW_TEST_CRASH_AT=<handover step>` | Adds a `testHooks` entry that sets `gateway.Config.Shard` so that `shard.Config.OnHandover` sends the process `SIGKILL` when a shard reaches that `shard.HandoverStep`. It writes `dgwtest: crashing at handover step ...` to stderr first and then blocks so the step never continues. Used for crash-recovery tests. |
| `identify_dgwtest.go` | `DGW_TEST_IDENTIFY_INTERVAL=<duration>` | Adds a `testHooks` entry that sets `gateway.Config.IdentifyInterval`, replacing the 5 s between logins per bucket so load tests can start thousands of shards quickly. A bad or non-positive duration exits 2. |
| `pprof_dgwtest.go` | `DGW_TEST_PPROF=<address>` | Imports `net/http/pprof` and serves the default mux (`/debug/pprof/...`) on that address in a goroutine, for profiling under load. |

`testHooks` (a `[]func(*gateway.Config)` in `main.go`) is empty in release
builds, and it is applied only for the `all` and `control` roles. The
pprof server starts in `init`, so in a test build it runs for any command
when the variable is set.
