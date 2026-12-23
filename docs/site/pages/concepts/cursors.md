```mermaid
flowchart LR
  subgraph S["stream room1"]
    direction LR
    A["a @1"] --> B["b @2"] --> C["c @2"] --> D["d @3"]
  end
  P["reader at 2, saw b"] -.->|Read From 2| B
  P -.->|keeps| C
  P -.->|keeps| D
```

| Term | Meaning |
|---|---|
| ID | tells entries apart; unique within a stream |
| cursor | orders the stream; compares as bytes; ties allowed |
| `From` | Read returns entries at or after this cursor |
| `Position` | the reader's last cursor and the IDs it saw there |
| floor | highest cursor removed by eviction or `Truncate` |
| `Truncated` | entries at or after `From` may be gone |
| `Version` | the stream's append count, for `Wait` |

## Item 1: Read from your last cursor, and drop what you saw there

A Read includes `From`, so ties at the reader's cursor come back. `Advance` drops the ones it saw.

```go run
package main

import (
	"context"
	"fmt"

	"github.com/panyam/eventkit"
)

func main() {
	ctx := context.Background()
	log := eventkit.NewMemoryLog[string](eventkit.MemoryOptions{})
	add := func(id string, n uint64) {
		req := eventkit.AppendRequest[string]{Stream: "room1", ID: id, Cursor: eventkit.EncodeUint64(n), Value: id}
		if _, err := log.Append(ctx, req); err != nil {
			panic(err)
		}
	}
	add("a", 1)
	add("b", 2)

	var pos eventkit.Position
	read := func() {
		page, err := log.Read(ctx, eventkit.ReadRequest{Stream: "room1", From: pos.Cursor, Limit: 10})
		if err != nil {
			panic(err)
		}
		var fresh []eventkit.Entry[string]
		pos, fresh = eventkit.Advance(pos, page.Entries)
		fmt.Printf("read %d, new %d:", len(page.Entries), len(fresh))
		for _, e := range fresh {
			fmt.Print(" ", e.ID)
		}
		fmt.Println()
	}
	read()
	add("c", 2) // ties with b
	add("d", 3)
	read()
}
```

| Output line | Why |
|---|---|
| `read 2, new 2: a b` | the first Read starts from the beginning |
| `read 3, new 2: c d` | b comes back at cursor 2, and `Advance` drops it |

## Item 2: Treat `Truncated` as a gap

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
	for _, n := range []uint64{1, 2, 3} {
		page, err := log.Read(ctx, eventkit.ReadRequest{Stream: "room1", From: eventkit.EncodeUint64(n), Limit: 10})
		if err != nil {
			panic(err)
		}
		fmt.Printf("from %d: %d entries, truncated %v\n", n, len(page.Entries), page.Truncated)
	}
}
```

| Output line | Why |
|---|---|
| `from 1: 3 entries, truncated true` | entries 1 and 2 were evicted |
| `from 2: 3 entries, truncated true` | the floor is 2, and Read includes `From` |
| `from 3: 3 entries, truncated false` | nothing at or after 3 is gone |

A whole-stream `Truncate` raises the floor to the stream's highest cursor.

## Item 3: Pick who sets the cursor

| Cursor set by | Fits |
|---|---|
| the Log, with an empty `Cursor` | one stream, any number of writers |
| one writer with its own sequence | a session or a run with one owner |
| a layer that hands out cursors in order | a sequencer in front of the Log |
| each writer's clock, with `EncodeTime` | many writers; readers resume from further back |

Pick one per stream. Minted cursors count 1, 2, 3 per stream, so they can sort below a writer's.

## Item 4: Set `Rules` to reject cursors that would break your readers

| `Rules` field | Rejects | With |
|---|---|---|
| `InOrder` | a cursor below the stream's highest | `ErrCursorOutOfOrder` |
| `Unique` | a cursor the stream already holds | `ErrCursorTaken` |

With `InOrder`, a reader never misses an entry. Without it, a late entry below a reader's
position is missed, unless that reader resumes from further back and keeps its own seen IDs.

## Item 5: Retry an Append with the same ID

An Append with an ID the stream holds stores nothing. It returns the stored entry with
`Duplicate` set.

```go run
package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/panyam/eventkit"
)

func main() {
	ctx := context.Background()
	log := eventkit.NewMemoryLog[string](eventkit.MemoryOptions{Rules: eventkit.Rules{InOrder: true}})
	for _, n := range []uint64{2, 2, 1} {
		req := eventkit.AppendRequest[string]{Stream: "room1", Cursor: eventkit.EncodeUint64(n), Value: "v"}
		_, err := log.Append(ctx, req)
		fmt.Printf("cursor %d: out of order %v\n", n, errors.Is(err, eventkit.ErrCursorOutOfOrder))
	}
	first, _ := log.Append(ctx, eventkit.AppendRequest[string]{Stream: "room1", ID: "msg-7", Cursor: eventkit.EncodeUint64(3), Value: "hi"})
	retry, _ := log.Append(ctx, eventkit.AppendRequest[string]{Stream: "room1", ID: "msg-7", Cursor: eventkit.EncodeUint64(4), Value: "hi"})
	fmt.Println("retry duplicate", retry.Duplicate, "same cursor", retry.Cursor == first.Cursor)
}
```

| Output line | Why |
|---|---|
| `cursor 2: out of order false`, twice | a tie isn't below the highest |
| `cursor 1: out of order true` | 1 is below 2 |
| `retry duplicate true same cursor true` | the retry gets the first Append's entry |

An evicted or truncated ID can come back as a new entry.

## Item 6: Encode numbers and times so bytes sort right

Cursors compare as bytes, so `"10"` sorts before `"9"`.

| Helper | Gives |
|---|---|
| `EncodeUint64(n)` | 20 zero-padded digits |
| `EncodeTime(t)` | `EncodeUint64` of Unix nanoseconds |
| `DecodeUint64`, `DecodeTime` | the value back, or `ErrNotEncoded` |

## Item 7: Wait on the Version, then Read

Every Append raises the stream's `Version`. A late entry below the reader's cursor wakes it too.

```mermaid
sequenceDiagram
  participant C as reader
  participant L as Log
  C->>L: Read From 5
  L-->>C: entries, Version 9
  C->>L: Wait After 9
  Note over L: Append
  L-->>C: Version 10
  C->>L: Read From 5
```

## See also

- [Get started](../get-started/index.md)
- `Log`, in the API reference
