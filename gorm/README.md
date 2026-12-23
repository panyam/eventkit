# ekgorm

`github.com/panyam/eventkit/gorm` puts eventkit's `Log` in SQL tables through GORM. It's tested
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
| `Table` | `"eventkit_log"` | entries table; the streams table adds `_streams` |
| `Rules` | none | the cursor checks Append runs |
| `TTL` | 0, keep until Truncate | each row's expiry |
| `Codec` | `eventkit.JSONCodec` | encodes values to bytes |
| `PollInterval` | 200ms | how often `Wait` checks the Version |
| `SkipAutoMigrate` | false | leave the schema to your migration tool |

| `SweeperOptions` field | Default | Meaning |
|---|---|---|
| `Table` | `"eventkit_log"` | the Log's table |
| `Interval` | 1 minute | time between sweeps |
| `Logger` | `log.Printf` | reports sweeps that delete rows, and failures |

## Tables

```mermaid
flowchart LR
  A[Append] -- "lock the stream row, INSERT" --> T[("eventkit_log")]
  A -- "version, mint, top" --> ST[("eventkit_log_streams")]
  R[Read] -- "WHERE stream = S AND cursor >= From" --> T
  S[Sweeper, every Interval] -- "DELETE WHERE expires_at < now" --> T
  S -- "raise floor" --> ST
```

| `eventkit_log` column | Type | Meaning |
|---|---|---|
| `seq` | autoincrement | insertion order; orders equal cursors |
| `stream` | text | stream name |
| `entry_id` | bytes | the entry's ID; unique with `stream` |
| `cursor` | bytes | the entry's cursor; indexed with `stream` |
| `payload` | bytes | the encoded value |
| `expires_at` | nullable time | set from `TTL`; the Sweeper deletes past it |

| `eventkit_log_streams` column | Meaning |
|---|---|
| `stream` | primary key |
| `version` | Appends so far; `Wait` polls it |
| `mint` | the last minted cursor's number |
| `top` | the highest cursor the stream has held |
| `floor` | the highest cursor removed |

## Cursors and eviction

Cursors and IDs are bytes, so Postgres and SQLite compare them byte by byte, with no collation.

Append and Truncate lock the stream's row first. Appends to one stream take turns, and each waiting
Append holds a connection. Size the pool for your busiest stream.

The Log has no per-stream cap. Rows expire after `TTL`, and a `Sweeper` deletes them. Each sweep
raises the stream's floor, so a Read from an older cursor reports `Truncated`.

Run one Sweeper per replica. Two sweepers deleting the same rows does no harm.

`Wait` polls, since SQL has no portable way to block on an insert.

## Upgrading from v0.0.1

The `cursor` column changed from int64 to bytes, and AutoMigrate can't convert it. Point the Log at a
new `Table`, or drop the old one first.
