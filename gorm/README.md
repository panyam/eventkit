# ekgorm

`github.com/panyam/eventkit/gorm` puts eventkit's `Log` in a SQL table through GORM. It's tested
on Postgres and SQLite. Every process pointed at the same database shares the streams.

```bash
go get github.com/panyam/eventkit/gorm
```

```go
package chat

import (
	"context"
	"time"

	"gorm.io/gorm"

	ekgorm "github.com/panyam/eventkit/gorm"
)

type Message struct {
	Room string `json:"room"`
	Text string `json:"text"`
}

func Start(ctx context.Context, db *gorm.DB) (*ekgorm.Log[Message], error) {
	log, err := ekgorm.NewLog(db, ekgorm.LogOptions[Message]{TTL: time.Hour})
	if err != nil {
		return nil, err
	}
	go ekgorm.NewSweeper(db, ekgorm.SweeperOptions{}).Run(ctx)
	return log, nil
}
```

## Options

| `LogOptions` field | Default | Meaning |
|---|---|---|
| `Table` | `"eventkit_log"` | table that holds every stream's rows |
| `TTL` | 0, keep until Truncate | each row's expiry |
| `Codec` | `eventkit.JSONCodec` | encodes values to bytes |
| `PollInterval` | 200ms | how often `Wait` checks `Latest` |
| `SkipAutoMigrate` | false | leave the schema to your migration tool |

| `SweeperOptions` field | Default | Meaning |
|---|---|---|
| `Table` | `"eventkit_log"` | the Log's table |
| `Interval` | 1 minute | time between sweeps |
| `Logger` | `log.Printf` | reports sweeps that delete rows, and failures |

## Table

```mermaid
flowchart LR
  A[Append] -- "INSERT, expires_at = now + TTL" --> T[("eventkit_log")]
  R[Read] -- "WHERE stream = S AND cursor > After" --> T
  S[Sweeper, every Interval] -- "DELETE WHERE expires_at < now" --> T
```

| Column | Type | Meaning |
|---|---|---|
| `id` | autoincrement | insertion order; supplies minted cursors |
| `stream` | text | stream name, indexed with `cursor` |
| `cursor` | int64 | the caller's cursor, or a copy of `id` |
| `payload` | bytes | the encoded value |
| `expires_at` | nullable time | set from `TTL`; the Sweeper deletes past it |

## Cursors and eviction

A minted cursor is the row's `id`, so minted cursors increase across all streams. A caller's
cursors may arrive in any order. Read filters by cursor value and returns rows in insertion order.

The Log has no per-stream cap. Rows expire after `TTL`, and a `Sweeper` deletes them. Read reports
`Truncated` when `After` is below the oldest cursor the stream still holds.

Run one Sweeper per replica. Two sweepers deleting the same rows does no harm.

`Wait` polls, since SQL has no portable way to block on an insert.
