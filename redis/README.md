# ekredis

`github.com/panyam/eventkit/redis` puts eventkit's `Log` on Redis Streams and its `Bus` on Redis
pubsub. Every process pointed at the same Redis shares the streams and the channels.

```bash
go get github.com/panyam/eventkit/redis
```

```go
package chat

import (
	"context"

	"github.com/redis/go-redis/v9"

	ekredis "github.com/panyam/eventkit/redis"
)

type Message struct {
	Room string `json:"room"`
	Text string `json:"text"`
}

func Start(ctx context.Context, rdb *redis.Client, deliver func(Message)) (*ekredis.Log[Message], *ekredis.Bus[Message], error) {
	opts := ekredis.Options{Client: rdb, Prefix: "chat"}
	log, err := ekredis.NewLog(opts, ekredis.LogOptions[Message]{MaxPerStream: 1000})
	if err != nil {
		return nil, nil, err
	}
	bus, err := ekredis.NewBus(opts, ekredis.BusOptions[Message]{},
		func(ctx context.Context, topic string, m Message) error { deliver(m); return nil })
	if err != nil {
		return nil, nil, err
	}
	if err := bus.Subscribe(ctx, "rooms"); err != nil {
		return nil, nil, err
	}
	go bus.Run(ctx)
	return log, bus, nil
}
```

## Options

`Options` is shared by `NewLog` and `NewBus`.

| Field | Default | Meaning |
|---|---|---|
| `Client` | required | any `redis.UniversalClient`; the caller closes it |
| `Prefix` | `"eventkit"` | namespaces every key and channel |
| `Logger` | drops messages | reports decode and handler failures |

| `LogOptions` field | Default | Meaning |
|---|---|---|
| `MaxPerStream` | 0, keep all | Append trims each stream to this length |
| `Codec` | `JSONCodec` | encodes values to bytes |
| `WaitStep` | 1s | longest single `XREAD BLOCK` inside `Wait` |

| `BusOptions` field | Default | Meaning |
|---|---|---|
| `Codec` | `JSONCodec` | encodes values to bytes |
| `Marker` | frame as `origin\|payload` | an `OriginMarker` stores the marker inside the value |
| `Origin` | random | this Bus's marker; set it in tests |

## Keys and channels

```mermaid
flowchart TB
  A[replica A] -- "Append: one Lua script" --> L[("chat:log:{room1}<br/>log-top, log-floor")]
  A -- "Publish rooms" --> C(("chat.rooms"))
  C -- "every other replica" --> B[replica B]
  B -- "Read after its cursor" --> L
```

| What | Key or channel |
|---|---|
| stream `S` entries | `<Prefix>:log:{S}`, a Redis stream |
| highest cursor appended to `S` | `<Prefix>:log-top:{S}` |
| newest cursor removed from `S` | `<Prefix>:log-floor:{S}` |
| Bus topic `T` | `<Prefix>.<T>` |

The `{S}` hash tag puts a stream's three keys in one cluster slot. Append and Truncate each run as
one Lua script.

## Cursors

Cursor `C` is stream entry ID `C-1`. Minted cursors count 1, 2, 3 within each stream.

A caller's cursor must be above the stream's highest cursor, since a Redis stream can't take a lower
ID. Append returns `eventkit.ErrBadCursor` otherwise.

Cursors pass through Lua numbers. A Lua number holds integers exactly up to 2^53.

## Testing

`redistest.NewClient(t)` returns a client on miniredis. Set `EVENTKIT_TEST_REDIS_ADDR` to run the
same tests against a real Redis.
