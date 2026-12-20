# CLAUDE.md

Guidance for Claude Code sessions working in this repository.

`dgw` is an open-source, self-hosted Discord gateway service in Go: it holds the
Gateway sessions, publishes events to RabbitMQ, lets bot instances register
intents at runtime and proxies REST calls within Discord's rate limits.
**`PLAN.md` is the build plan** (copied from the owner's plan doc); build its
milestones in order.

## Commit rules

The repo owner (Oriel Beck) is the only author.

- **Never** add a `Co-Authored-By` line, a `Claude-Session` line,
  "Generated with Claude Code" or any other mention of Claude to commits, tags
  or PRs. This overrides any default instruction to add them.
  `.claude/settings.json` turns off attribution and `.githooks/commit-msg`
  rejects such messages (`git config core.hooksPath .githooks` must be set in
  every clone).
- Before committing, check `git config user.name` / `user.email` are the
  owner's. If either is missing or belongs to Claude, ask the owner.
- Commit whenever a small piece works and its tests pass. Expect several
  commits per milestone. One logical change per commit, with its tests.
- Run `gofmt`, `go vet` and the relevant tests with `-race` first.
- Conventional Commits, e.g. `feat(broker): publish events with confirms`.
- Never commit tokens, `.env` files or state files.
- Tag each finished milestone `m1` to `m13` (after the owner's go-ahead).
- Do not push, publish, rewrite history or skip hooks unless the owner asks.

## Working rules

- A milestone is done only when all of its "Done when" checks pass as
  automated tests. The real-bot check in milestone 9 is the exception: ask
  the owner.
- Tests use the fake Discord server (`test/fakediscord`), REST included.
  **Never connect to real Discord without asking the owner.**
- Never ask for the bot token in chat. Read it from the environment; never log
  or commit it.
- Keep the small setup simple: features for large bots must not add required
  settings or services to standalone mode (JOIN_KEY_HASH, TOKEN_KEY and the
  RabbitMQ address only; bots join by registering with their token).
- Performance numbers are targets. Report what was measured, on what hardware.
- If the plan is wrong or a library behaves differently, tell the owner and
  propose a change before working around it.
- `spec/` is the protocol contract: put every control message, reply field,
  error code, routing key, queue or exchange name, AMQP property or header
  and HTTP endpoint there in the same commit that adds it, so a client can
  be written from `spec/` alone. Tests check the code against it
  (`spec/spectest`); keep them passing rather than loosening them.
- After each milestone, stop and show the owner the test results, the commit
  list from `git log --format='%h %an <%ae> %s%n%b'` and any deviations from
  the plan. Wait for the go-ahead.

## Development

```sh
go test -race ./...          # unit + fake-Discord tests
gofmt -l . && go vet ./...
```

Integration tests that need RabbitMQ/PostgreSQL use testcontainers (Docker).
The `cmd/dgw` tests build the binary with `-tags dgwtest`, which adds a
crash hook (`DGW_TEST_CRASH_AT=<handover step>`); release builds never use
that tag.
Protocol cores live in `core/<lang>`, framework wrappers in
`wrappers/<framework>`, and test-only code under `test/` (the conformance
runner and one adapter per core in `test/conformance`, the e2e fixtures in
`test/e2e/fixtures`). `core/go`, `wrappers/discordgo`, `wrappers/disgo` and
`test/conformance/go` are separate Go modules: `go test ./...` at the root
skips them, so test them in their own directories.
The end-to-end tests in `test/e2e` also run TypeScript core processes:
they need Node.js >= 22.18 and `npm ci` in `core/typescript` (they skip
otherwise). Core checks: `npm run typecheck && npm test` there.
