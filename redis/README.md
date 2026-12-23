# ekredis

`github.com/panyam/eventkit/redis` puts eventkit's `Log` in Redis sorted sets and its `Bus` on Redis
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
| `MaxPerStream` | 0, keep all | Append drops the lowest cursors past this length |
| `Rules` | none | the cursor checks Append runs |
| `Codec` | `JSONCodec` | encodes values to bytes |
| `WaitStep` | 1s | longest block inside `Wait` before it rechecks the Version |

| `BusOptions` field | Default | Meaning |
|---|---|---|
| `Codec` | `JSONCodec` | encodes values to bytes |
| `Marker` | frame as `origin\|payload` | an `OriginMarker` stores the marker inside the value |
| `Origin` | random | this Bus's marker; set it in tests |

## Keys and channels

```mermaid
flowchart TB
  A[replica A] -- "Append: one Lua script" --> L[("chat:log:{room1}<br/>log-ids, log-vals, log-meta")]
  L -- "PUBLISH Version" --> W(("chat:log-wake:{room1}"))
  W -- "wakes Wait" --> B[replica B]
  B -- "Read from its cursor" --> L
```

| What | Key or channel |
|---|---|
| stream `S` entries, by cursor | `<Prefix>:log:{S}`, a sorted set with every score 0 |
| ID to member | `<Prefix>:log-ids:{S}`, a hash |
| ID to encoded value | `<Prefix>:log-vals:{S}`, a hash |
| version, top, floor, mint counter | `<Prefix>:log-meta:{S}`, a hash |
| Append wake-ups for `S` | `<Prefix>:log-wake:{S}` |
| Bus topic `T` | `<Prefix>.<T>` |

The `{S}` hash tag puts a stream's keys in one cluster slot. Append, Read, Tail and Truncate each
run as one Lua script.

## Cursors

A sorted-set member is cursor, NUL, seq, NUL, ID. Every score is 0, so `ZRANGEBYLEX` reads by cursor.
The seq is the stream's Version at the Append, so equal cursors keep append order. A cursor or an ID
may not contain a NUL byte.

Minted cursors count 1, 2, 3 within each stream, through `eventkit.EncodeUint64`.

## Testing

`redistest.NewClient(t)` returns a client on miniredis. Set `EVENTKIT_TEST_REDIS_ADDR` to run the
same tests against a real Redis.
