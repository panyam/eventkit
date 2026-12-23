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
- A malformed or rejected argument returns a sentinel: `ErrBadCursor`, `ErrBadID`,
  `ErrCursorOutOfOrder` or `ErrCursorTaken`.

## Concurrency

Every implementation is safe for concurrent use and does its own locking. Callers hold no lock
around a call.

## IDs and cursors

- An ID is unique within a stream while its entry is kept. An Append with a kept ID stores nothing
  and returns the stored entry with `Duplicate` set.
- A cursor is a string, compared as bytes. Ties are allowed, and equal cursors keep append order.
  `""` sits before the first entry.
- Neither may contain a NUL byte.
- Reads include `From`. A page never ends partway through one cursor's entries, and entries at
  `From` don't count against `Limit`.
- Minted cursors increase within a stream. A backend mints them with `EncodeUint64`.
- A backend takes `Rules` as an option and enforces both fields.
- A stream keeps its Version and its highest cursor through eviction and Truncate.
- `Truncated` may be conservative. It must be true when entries at or after `From` are gone, and
  false when nothing was ever removed from the stream.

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
