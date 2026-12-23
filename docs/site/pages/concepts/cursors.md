```mermaid
flowchart LR
  subgraph S["stream room1, MaxPerStream 3"]
    direction LR
    G1[1]:::gone --> G2[2]:::gone --> E3[3] --> E4[4] --> E5[5]
  end
  F[floor = 2] -.-> G2
  R["Read After 3"] -.->|returns 4, 5| E4
  classDef gone fill:#eee,stroke:#bbb,color:#999,stroke-dasharray: 4 3
```

| Term | Meaning |
|---|---|
| cursor | base-10 int64 string; `""` sits before the first entry |
| `After` | Read returns entries with a greater cursor |
| `Next` | the cursor to pass on the following Read |
| floor | newest cursor removed by eviction or `Truncate` |
| `Truncated` | entries after `After` may be gone |

## Item 1: Read strictly after the last cursor you saw

Any replica on the same backend returns each later entry once.

| `After` | Entries returned, stream holds 3, 4, 5 |
|---|---|
| `""` | 3, 4, 5 |
| `"3"` | 4, 5 |
| `"5"` | none |

## Item 2: Resume from `Next`, even on an empty page

Store `Next` after every Read.

| Read result | `Next` |
|---|---|
| entries returned | the last returned cursor |
| nothing matched, stream has entries | `Latest` |
| stream is empty | `After`, unchanged |

## Item 3: Treat `Truncated` as a gap, and start again from `Latest`

Eviction or `Truncate` may have removed entries the reader never saw.

```go run
package main

import (
	"context"
	"fmt"

	"github.com/panyam/eventkit"
)

func main() {
	ctx := context.Background()
	log := eventkit.NewMemoryLog[string](eventkit.MemoryOptions{MaxPerStream: 3})
	for _, v := range []string{"a", "b", "c", "d", "e"} {
		if _, err := log.Append(ctx, eventkit.AppendRequest[string]{Stream: "room1", Value: v}); err != nil {
			panic(err)
		}
	}
	for _, after := range []string{"1", "2", "3"} {
		page, err := log.Read(ctx, eventkit.ReadRequest{Stream: "room1", After: after, Limit: 10})
		if err != nil {
			panic(err)
		}
		fmt.Printf("after %s: %d entries, truncated %v\n", after, len(page.Entries), page.Truncated)
	}
}
```

| Output line | Why |
|---|---|
| `after 1: 3 entries, truncated true` | entry 2 was evicted unseen |
| `after 2: 3 entries, truncated true` | `After` equals the floor; reported to be safe |
| `after 3: 2 entries, truncated false` | nothing after 3 is gone |

## Item 4: Let the Log mint cursors, or mint all of them yourself

An empty `AppendRequest.Cursor` asks the Log to mint one. Use one source per stream.

| Backend | Minted cursors increase | Caller cursors |
|---|---|---|
| memory | across all streams | any order |
| Redis | within each stream | must exceed the stream's highest |
| SQL | across all streams | any order |

Portable code relies only on minted cursors increasing within one stream.

## Item 5: Compare cursors as numbers, never as strings

`"100"` comes after `"9"`. `ParseCursor` returns `ErrBadCursor` for a negative or non-numeric cursor.

```go
package cursors

import "github.com/panyam/eventkit"

// Newer reports whether cursor a comes after cursor b.
func Newer(a, b string) (bool, error) {
	x, err := eventkit.ParseCursor(a)
	if err != nil {
		return false, err
	}
	y, err := eventkit.ParseCursor(b)
	if err != nil {
		return false, err
	}
	return x > y, nil
}
```

## Item 6: Wait, then Read

`Log.Wait` returns once the newest cursor passes `After`. A `Truncate` can still remove that entry first.

```mermaid
sequenceDiagram
  participant C as reader
  participant L as Log
  C->>L: Wait After 5
  Note over L: Append cursor 6
  L-->>C: Latest 6
  C->>L: Read After 5
  L-->>C: entry 6, Next 6
```

## See also

- [Get started](../get-started/index.md)
- `Log`, in the API reference
