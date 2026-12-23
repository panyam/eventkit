```mermaid
flowchart TB
  subgraph one["one process"]
    direction LR
    ML[MemoryLog] --- MB[MemoryBus]
  end
  subgraph redis["replicas on Redis"]
    direction LR
    RL[ekredis.Log] --- RB[ekredis.Bus]
  end
  subgraph sql["replicas on SQL"]
    direction LR
    GL[ekgorm.Log] --- RB2[ekredis.Bus]
  end
  one ~~~ redis ~~~ sql
```

| Backend | Evicts by | `Wait` | Minted cursors increase |
|---|---|---|---|
| `MemoryLog` | count per stream | channel wake-up | across all streams |
| `ekredis.Log` | count per stream | `XREAD BLOCK` | within each stream |
| `ekgorm.Log` | TTL, with a `Sweeper` | polls `Latest` | across all streams |

## Choosing a backend

The first row that answers yes wins.

| Question | Use |
|---|---|
| Does one process do all the reading and writing? | `MemoryLog` and `MemoryBus` |
| Must entries survive a Redis restart, or be queried in SQL? | `ekgorm.Log` and `ekredis.Bus` |
| Otherwise | `ekredis.Log` and `ekredis.Bus` |

## Item 1: Cap Redis streams by count, and expire SQL rows by time

A Redis Log trims on Append. A SQL Log waits for `TTL` and a `Sweeper`.

| Setting | Backend | Effect |
|---|---|---|
| `MemoryOptions.MaxPerStream` | memory | keep the newest N per stream |
| `ekredis.LogOptions.MaxPerStream` | Redis | keep the newest N per stream |
| `ekgorm.LogOptions.TTL` | SQL | each row expires after this long |

## Item 2: Pair a SQL Log with a Redis Bus

SQL has no portable push, so `ekgorm.Log` comes without a Bus. Any `Bus` works beside any `Log`.

```go
package chat

import (
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"github.com/panyam/eventkit"
	ekgorm "github.com/panyam/eventkit/gorm"
	ekredis "github.com/panyam/eventkit/redis"
)

func Open(db *gorm.DB, rdb *redis.Client, h eventkit.Handler[string]) (eventkit.Log[string], eventkit.Bus[string], error) {
	log, err := ekgorm.NewLog(db, ekgorm.LogOptions[string]{})
	if err != nil {
		return nil, nil, err
	}
	bus, err := ekredis.NewBus(ekredis.Options{Client: rdb}, ekredis.BusOptions[string]{}, h)
	if err != nil {
		return nil, nil, err
	}
	return log, bus, nil
}
```

## Item 3: Give each application its own prefix or table

Two applications sharing a server need separate names.

| Backend | Setting | Default |
|---|---|---|
| Redis | `ekredis.Options.Prefix` | `"eventkit"` |
| SQL | `ekgorm.LogOptions.Table` | `"eventkit_log"` |

## See also

- [redis package](../../../../redis/README.md)
- [gorm package](../../../../gorm/README.md)
