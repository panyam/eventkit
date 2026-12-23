# NOTES

Why the code has its shape, and what bit us. Internal.

## Origin

eventkit came out of mcpkit's events extension (panyam/mcpkit#1817). chakra needed the same
cursored log for a session's events (panyam/chakra#683), and importing mcpkit's version would have
put an MCP wire type into chakra's agent layer. mcpkit and chakra both take eventkit as a
dependency, with eventkit released first.

## The memory Log doesn't use gocurrent.Queue

The ticket planned a MemoryLog on `gocurrent.Queue`. The Queue addresses entries by position, and
it has no truncate by cursor. mcpkit's buffer takes caller cursors in any order and truncates a
prefix by cursor value. So MemoryLog keeps its own slice per stream, and a channel that closes on
each Append wakes Waits. The core module ended up with no dependencies.

## Redis cursors

- Cursor C is stream entry ID `C-1`. Redis rejects `0-0`, and a sequence of 1 keeps cursor 0
  legal.
- A Redis stream rejects an ID at or below its last ID, even after `XTRIM` empties it. So the redis
  Log keeps a `log-top` key per stream. Append rejects a caller cursor at or below it, and Truncate
  of the whole stream keeps it.
- `XADD MAXLEN ~` trims without saying what it removed. The append script trims exactly with
  `XTRIM MAXLEN`, after reading the newest entry it drops into the `log-floor` key. `Truncated`
  compares against that floor, as MemoryLog does.
- Lua numbers hold integers exactly up to 2^53. Cursors past that lose precision in the scripts.

## gorm Truncated

The gorm Log keeps no floor. It reports `Truncated` when the cursor is below the oldest cursor the
stream keeps. That's mcpkit's old behaviour. A stream with sparse caller cursors (5, 9) reports
`Truncated` for cursor 3 even though nothing was removed. Minted cursors are sparse per stream too,
because all streams share the ID sequence. A floor table would fix it if a reader ever trips on it.

## gorm Wait polls

Wait polls `Latest` every `PollInterval`. Postgres `LISTEN/NOTIFY` would wake it at once, but
SQLite has nothing like it. Poll until a caller needs lower latency.

## Tests

- `make test` needs no Docker. Redis tests use miniredis, and gorm tests use in-memory SQLite.
- `make testpg` runs the same suites against Postgres 17 and Redis 7 in Docker. Run it after
  touching a Lua script or a SQL query. miniredis and SQLite accept things the real servers reject.
- `conformance` uses the standard library only, so the core module has no test dependencies.

## Docs site

The generator is a copy of chakra's `docs/site`, not a dependency, since the sites will diverge.
The site publishes on each release, so it matches the version `go get` installs. A doc fix merged
between releases shows after the next tag, or after a manual run of `pages.yml`.

The `github-pages` environment accepts `v*` tags as well as `main`. Without the tag rule, a
release run fails at deploy.

The root README's Go blocks use the `sketch` fence, so the exercise skips them. Complete programs
live on the Get started page.

## CI gaps

- CI runs `make ci-test` and `make ci-docsite`. Neither one runs Postgres or real Redis.
- The vulncheck workflow scans the root module. The satellites hold the drivers.
  The scan may not reach them.
- The pages workflow runs only on a release, so a PR can't show that the deploy works.
