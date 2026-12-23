# Store conventions

Every interface in eventkit, and every backend of one, follows these rules. They came from
mcpkit's events extension (`experimental/ext/events/STORAGE_SEAMS.md`). eventkit took them over
along with the Log and the Bus.

## One interface per concern

`Log` and `Bus` are separate, and nothing bundles them. A backend implements the ones it can. The
gorm module has a Log and no Bus, because SQL has no pub/sub worth using.

## Request and response structs

```go
Method(ctx context.Context, req XRequest) (XResponse, error)
```

- `ctx` comes first, for cancellation, deadlines and trace context.
- Each operation has its own request and response type. A new field doesn't change the signature,
  and the shape maps one to one onto a gRPC service.
- The error is for storage failures: a dropped connection, a failed transaction, a bad encoding.
  Routine absence goes in the response, as an empty cursor, no entries, or `Truncated`.
- A malformed argument, such as a cursor that isn't a number, returns `ErrBadCursor` or a
  similar sentinel.

## Concurrency

Every implementation is safe for concurrent use and does its own locking. Callers hold no lock
around a call.

## Cursors

- A cursor is a non-negative base-10 int64 string, compared numerically. `""` sits before the
  first entry.
- Reads are strictly after a cursor.
- Minted cursors increase within a stream and never repeat.
- `Truncated` may be conservative. It must be true when entries after the cursor are gone, and it
  must be false when nothing was ever removed from the stream.

## Constructors

- A backend's constructor takes its client or connection, then an options struct. The caller opens
  and closes the client. `Close` never closes it.
- Zero option values mean defaults.

## What a store isn't

- A transaction layer. Each call is atomic on its own. No call spans two stores.
- A cache. A backend decides its own caching.
- A migration tool. `ekgorm` runs `AutoMigrate` by default for development. Production turns it
  off with `SkipAutoMigrate`.

## Adding a backend

1. Put it in its own module when it needs a driver, so the core keeps no dependencies.
2. Run `conformance.RunLog` or `conformance.RunBus` against it in a `_test.go`.
3. Break one method on purpose and watch the suite go red before trusting it green.
4. Add a row to the backend table in `README.md`.
