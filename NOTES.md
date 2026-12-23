# NOTES

Why the code has its shape, and what bit us. Internal.

## Origin

eventkit came out of mcpkit's events extension (panyam/mcpkit#1817). chakra needed the same
cursored log for a session's events (panyam/chakra#683), and importing mcpkit's version would have
put an MCP wire type into chakra's agent layer. mcpkit and chakra both take eventkit as a
dependency, with eventkit released first.

## IDs apart from cursors (#4)

v0.0.1 had one field for both jobs: `AppendRequest.Cursor` set the position and was the only way
to tell entries apart. Writers raced when they picked cursors from a shared `INCR`. Replica A took 6, B
took 7, B appended first, and a reader passed 7 before 6 arrived. v0.0.2 splits the two.

- The ID is for dedup. It's unique within a stream, and only kept entries count. An evicted ID can
  come back.
- The cursor is for order. Ties are allowed, so the Read includes `From`, and the reader drops seen
  IDs. A page never ends partway through one cursor's entries. Otherwise a tie larger than `Limit`
  would hand the same page back forever.
- `Wait` moved to a per-stream Version. A cursor can't wake a reader for a late entry below its
  position, and an append count can.
- The caller decides who picks the cursor. `Rules` let a Log reject cursors that would break the
  caller's readers.
  The Log can't know writers' clock skew, so the resume window belongs to the reader.

## The memory Log doesn't use gocurrent.Queue

The Queue addresses entries by position, and it can't insert a late cursor in the middle. MemoryLog
keeps a sorted slice per stream, and a channel that closes on each Append wakes Waits.

## Redis layout

- A Redis stream entry ID must be `<int>-<int>`, so it can't hold a writer's cursor. The Log uses a
  sorted set with every score 0. Redis sorts such a set by member bytes. A member is cursor NUL seq NUL id, so
  cursors and IDs may not contain NUL.
- Lua's `<` on strings follows the server's locale. The scripts compare bytes by hand.
- miniredis supports `PUBLISH` inside a script. Wait subscribes before it reads the Version, so a
  publish between the two still wakes it, and it rechecks every `WaitStep` in case one is lost.

## gorm locking

Append and Truncate start by updating the stream's row. The update locks the row on Postgres. Appends to one
stream take turns, and two Appends of one ID store it once. Each waiting Append holds a pool
connection. The conformance test with 100 concurrent Appends passed Postgres's 100 connections
until the test pool was capped at 20.

Cursors are `bytea` on Postgres. A `text` column would compare by collation, and en_US doesn't sort
by bytes. Postgres has no `max(bytea)`, so the Sweeper finds each stream's highest swept cursor with
`ORDER BY cursor DESC LIMIT 1`.

## gorm Wait polls

Wait polls the Version every `PollInterval`. Postgres `LISTEN/NOTIFY` would wake it at once, but
SQLite has nothing like it. Poll until a caller needs lower latency.

## Consumers

- mcpkit (panyam/mcpkit#1818) sets the event's ID as the entry ID and sends the Log's cursor on the
  wire. A poller passes `From` and drops IDs it has seen.
- chakra (panyam/chakra#683) uses one stream per run, with chakra's seq through `EncodeUint64`. One
  writer per session meets `InOrder` and `Unique`.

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

`goapi.Attach` fails the exercise on a qualified name in a code span that no longer resolves, such
as a removed field. An upgrade table names removed API in plain text for that reason.

The root README's Go blocks use the `sketch` fence, so the exercise skips them. Complete programs
live on the Get started page.

## CI gaps

- CI runs `make ci-test` and `make ci-docsite`. Neither one runs Postgres or real Redis.
- The vulncheck workflow scans the root module. The satellites hold the drivers.
  The scan may not reach them.
- The pages workflow runs only on a release, so a PR can't show that the deploy works.
