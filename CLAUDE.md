# CLAUDE.md — eventkit

Go library: a cursored event `Log` and a pub/sub `Bus`, generic over the payload. mcpkit and
chakra depend on it. This file is a router.

## Commands

```bash
make test      # every module; no Docker
make testpg    # gorm on Postgres 17 and redis on Redis 7, in Docker
make lint      # go vet, every module
make tidy      # after changing imports in any module
make ci        # what CI runs (scripts/ci.sh); make hooks installs the pre-push hook
make docsite-serve     # the docs site on :8085/eventkit/ with live rebuild
make docsite-exercise  # broken links, stale API names, Go blocks that don't compile
make docsite-check     # docsite-diet budgets on every site page
```

## Layout

| Path | What |
|---|---|
| `log.go`, `memory.go` | `Log` interface, `Rules`, `Advance`, `MemoryLog` |
| `bus.go` | `Bus` interface, `Hub` and `MemoryBus` |
| `cursor.go` | `EncodeUint64`, `EncodeTime` and their decoders |
| `codec.go` | `Codec`, `JSONCodec` |
| `conformance/` | `RunLog`, `RunBus`; every backend runs them |
| `redis/` (module `ekredis`) | `Log` in sorted sets, `Bus` on pubsub, `redistest` |
| `gorm/` (module `ekgorm`) | `Log` on Postgres and SQLite, `Sweeper` |
| `docs/site/` (own module) | the docs site; `docs/site/README.md` explains it |

`CONVENTIONS.md` has the API rules. `NOTES.md` explains the shape and what bit us.

## Rules that cause wrong edits

- The core module has no dependencies, test ones included. Drivers go in a satellite module.
- Every backend runs the conformance suite. Change the contract in `conformance/` first, then the
  backends.
- After touching a Lua script or SQL, run `make testpg`. miniredis and SQLite are lenient.
- Satellites point at the core through `replace => ../` on `main`. A release strips it
  (`RELEASING.md`).
- Run `go test` inside a satellite directory. The root `./...` skips satellite modules.
- A site page under `docs/site/pages/` must pass docsite-diet's audit, and its Go blocks
  compile. Run `make docsite-exercise docsite-check` after editing one, or a README with Go blocks.
- `scripts/docsite-audit.py` is a copy from panyam/skills. Update it from there.
- Never `gofmt -w` a glob. Format files by name.
- Never add Claude or AI attribution to commits, PRs or issues.
