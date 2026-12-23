# eventkit

A cursored event log and a pub/sub bus for Go, with in-process, Redis and SQL backends.

Say a client follows a stream of events, drops its connection, and reconnects to a different
replica. It sends the last cursor it saw. The replica reads the shared log after that cursor, and
the client gets every later event once, with none missing or doubled. eventkit supplies that log
and the bus that tells other replicas about new events.

```bash
go get github.com/panyam/eventkit         # Log, Bus, cursor providers, memory backends
go get github.com/panyam/eventkit/redis   # Log on Redis Streams, Bus on Redis pubsub
go get github.com/panyam/eventkit/gorm    # Log on Postgres or SQLite through GORM
```

The core module has no dependencies. Drivers live in the satellite modules.

## Log

```go sketch
log := eventkit.NewMemoryLog[Event](eventkit.MemoryOptions{MaxPerStream: 1000})

resp, _ := log.Append(ctx, eventkit.AppendRequest[Event]{Stream: "chat", Value: ev}) // mints resp.Cursor

page, _ := log.Read(ctx, eventkit.ReadRequest{Stream: "chat", After: lastSeen, Limit: 100})
if page.Truncated {
	// Entries after lastSeen were evicted. Start again from Latest.
}
lastSeen = page.Next

log.Wait(ctx, eventkit.WaitRequest{Stream: "chat", After: lastSeen}) // blocks until something newer
```

A cursor is a base-10 integer string. Reads are strictly after the cursor. A Log mints cursors
when `AppendRequest.Cursor` is empty, or stores the caller's.

| Backend | Constructor | Evicts by | Wait |
|---|---|---|---|
| memory | `eventkit.NewMemoryLog` | count per stream | channel wake-up |
| Redis Streams | `ekredis.NewLog` | count per stream | `XREAD BLOCK` |
| Postgres, SQLite | `ekgorm.NewLog` | TTL, with `ekgorm.Sweeper` | polls `Latest` |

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

## Cursor providers

A writer that mints its own cursors picks a `CursorProvider`. `InProcessCursors` suits one
writer. `Int64IncrCursors` runs on a shared counter such as a Redis `INCR`. A store with
`ProvidesCursor(stream) == true` mints on write instead, and every Log here does.

## Conformance

`conformance.RunLog` and `conformance.RunBus` define the contract. Every backend runs them, and a
new backend should too:

```go sketch
func TestMyLog(t *testing.T) {
	conformance.RunLog(t, func(t *testing.T) eventkit.Log[string] { return newMyLog(t) },
		conformance.LogOptions{MaxPerStream: 50})
}
```

`CONVENTIONS.md` has the API shape every store follows.
