# eventkit

A cursored event log and a pub/sub bus for Go, with in-process, Redis and SQL backends.

Say a client follows a stream of events, drops its connection, and reconnects to a different
replica. It sends the last cursor it saw. The replica reads the shared log from that cursor. The
client drops the IDs it already saw there, and gets every later event once. eventkit supplies that
log and the bus that tells other replicas about new events.

```bash
go get github.com/panyam/eventkit         # Log, Bus, memory backends
go get github.com/panyam/eventkit/redis   # Log in Redis sorted sets, Bus on Redis pubsub
go get github.com/panyam/eventkit/gorm    # Log on Postgres or SQLite through GORM
```

The core module has no dependencies. Drivers live in the satellite modules.

## Log

```go sketch
log := eventkit.NewMemoryLog[Event](eventkit.MemoryOptions{MaxPerStream: 1000})

// ID and Cursor are optional. An empty one is minted.
resp, _ := log.Append(ctx, eventkit.AppendRequest[Event]{Stream: "chat", ID: ev.ID, Value: ev})

page, _ := log.Read(ctx, eventkit.ReadRequest{Stream: "chat", From: pos.Cursor, Limit: 100})
if page.Truncated {
	// Entries at or after pos.Cursor were evicted. Start again from Latest.
}
pos, fresh := eventkit.Advance(pos, page.Entries) // drops what pos already saw

log.Wait(ctx, eventkit.WaitRequest{Stream: "chat", After: page.Version}) // blocks until an Append
```

Each entry has an ID and a cursor. The ID is unique within a stream, and an Append with an ID the
stream holds returns the stored entry with `Duplicate` set. The cursor orders the stream, compares
as bytes, and may tie. Reads include `From`. `Rules{InOrder, Unique}` set which writer cursors a Log
rejects.

| Backend | Constructor | Evicts by | Wait |
|---|---|---|---|
| memory | `eventkit.NewMemoryLog` | count per stream | channel wake-up |
| Redis | `ekredis.NewLog` | count per stream | pubsub from each Append |
| Postgres, SQLite | `ekgorm.NewLog` | TTL, with `ekgorm.Sweeper` | polls the Version |

## Bus

```go sketch
bus, _ := ekredis.NewBus(ekredis.Options{Client: rdb}, ekredis.BusOptions[Event]{},
	func(ctx context.Context, topic string, ev Event) error { return deliverLocally(ev) })
bus.Subscribe(ctx, "chat")
go bus.Run(ctx)
bus.Publish(ctx, "chat", ev) // every other replica's handler runs; this one's doesn't
```

Delivery is at most once. A Bus drops its own publishes using an origin marker.
`ekredis.OriginMarker` keeps the marker inside the value, for a payload with a metadata field.

## Cursors

Cursors compare as bytes, so `"10"` sorts before `"9"`. `EncodeUint64` and `EncodeTime` pad
numbers to 20 digits, so byte order matches numeric order. The Log mints cursors with
`EncodeUint64`, counting 1, 2, 3 per stream.

## Conformance

`conformance.RunLog` and `conformance.RunBus` define the contract. Every backend runs them, and a
new backend should too:

```go sketch
func TestMyLog(t *testing.T) {
	conformance.RunLog(t, func(t *testing.T, rules eventkit.Rules) eventkit.Log[string] {
		return newMyLog(t, rules)
	}, conformance.LogOptions{MaxPerStream: 50})
}
```

`CONVENTIONS.md` has the API shape every store follows.

## Upgrading from v0.0.1

| v0.0.1 | v0.0.2 |
|---|---|
| ReadRequest's After field, strictly after | `ReadRequest.From`, inclusive; drop seen IDs with `Advance` |
| ReadResponse's Next field | the last entry's cursor, kept in a `Position` |
| a cursor in Wait's request, Latest in its response | `Version` in both |
| `CursorProvider`, `InProcessCursors`, `Int64IncrCursors` | let the Log mint, or set `AppendRequest.Cursor` |
| `ParseCursor`, `FormatCursor` | `EncodeUint64`, `DecodeUint64` |
| int64 cursors, compared as numbers | strings, compared as bytes |
| the Redis Log on a Redis stream | a sorted set; old keys aren't read |
| the gorm `cursor` column as int64 | bytes; use a new `Table` |
