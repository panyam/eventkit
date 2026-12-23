```mermaid
flowchart LR
  A[Append] -->|expires_at = now + TTL| T[(table)]
  S[Sweeper.Run] -->|every Interval| D{expires_at < now?}
  D -->|yes| X[DELETE]
  X --> T
  X --> F[raise the floor]
  R[Read] -->|Truncated if From <= floor| T
```

| Part | Job |
|---|---|
| `ekgorm.LogOptions.TTL` | sets `expires_at` on each new row |
| `ekgorm.Sweeper` | deletes expired rows on a timer |
| `Sweeper.SweepOnce` | one sweep; returns rows removed |

## Item 1: Set a TTL on the Log, and sweep the same table

The Log only stamps the expiry. Reads still return an expired row until a Sweeper deletes it.

```go
package chat

import (
	"context"
	"time"

	"gorm.io/gorm"

	ekgorm "github.com/panyam/eventkit/gorm"
)

func Open(ctx context.Context, db *gorm.DB) (*ekgorm.Log[string], error) {
	log, err := ekgorm.NewLog(db, ekgorm.LogOptions[string]{Table: "chat_log", TTL: time.Hour})
	if err != nil {
		return nil, err
	}
	sweeper := ekgorm.NewSweeper(db, ekgorm.SweeperOptions{Table: "chat_log", Interval: time.Minute})
	go sweeper.Run(ctx)
	return log, nil
}
```

## Item 2: Run a Sweeper on every replica

A second DELETE of the same rows finds nothing.

| Replicas | Sweepers | Effect |
|---|---|---|
| 1 | 1 | rows go within one `Interval` of expiry |
| 3 | 3 | same, with extra empty DELETEs |
| 3 | 0 | rows pile up forever |

## Item 3: Expect `Truncated` after a sweep

Each sweep raises the stream's floor to the highest cursor it deleted.

| Reader's `From` | Highest cursor swept | `Truncated` |
|---|---|---|
| 4 | 9 | true |
| 9 | 9 | true |
| 10 | 9 | false |

## Item 4: Call `SweepOnce` from a test or a cron job

`SweepOnce` returns the number of rows it deleted.

```go
package chat

import (
	"context"
	"testing"

	"gorm.io/gorm"

	ekgorm "github.com/panyam/eventkit/gorm"
)

func SweepNow(t *testing.T, db *gorm.DB) int64 {
	n, err := ekgorm.NewSweeper(db, ekgorm.SweeperOptions{Table: "chat_log"}).SweepOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return n
}
```

## See also

- [gorm package](../../../../gorm/README.md): the table's columns and every option
