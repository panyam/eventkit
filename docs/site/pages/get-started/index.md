```mermaid
sequenceDiagram
  participant A as replica A
  participant L as Log
  participant B as Bus
  participant R as replica B
  A->>L: Append "hello"
  L-->>A: cursor 1
  A->>B: Publish room1
  B->>R: handler runs
  R->>L: Read from its last cursor
  L-->>R: entry 1
```

| Part | Job |
|---|---|
| `Log` | stores each stream's entries, ordered by cursor |
| `Bus` | tells other replicas that a stream changed |
| ID, cursor | the ID tells entries apart; the cursor orders them |
| backend | memory, Redis or SQL; same API on each |

## Item 1: Install the core first

The core module has no dependencies. Add a satellite when you need a shared backend.

```bash
go get github.com/panyam/eventkit         # Log, Bus, memory backends
go get github.com/panyam/eventkit/redis   # Redis sorted sets and pubsub
go get github.com/panyam/eventkit/gorm    # Postgres or SQLite
```

## Item 2: Append, then read from where you left off

A reader keeps a `Position`. Each Read starts at its cursor, and `Advance` drops what it already
saw.

```go run
package main

import (
	"context"
	"fmt"

	"github.com/panyam/eventkit"
)

func main() {
	ctx := context.Background()
	log := eventkit.NewMemoryLog[string](eventkit.MemoryOptions{MaxPerStream: 100})
	var pos eventkit.Position

	read := func() {
		page, err := log.Read(ctx, eventkit.ReadRequest{Stream: "room1", From: pos.Cursor, Limit: 10})
		if err != nil {
			panic(err)
		}
		var fresh []eventkit.Entry[string]
		pos, fresh = eventkit.Advance(pos, page.Entries)
		for _, e := range fresh {
			fmt.Println("read", e.Value)
		}
	}

	for _, msg := range []string{"hello", "how are you"} {
		if _, err := log.Append(ctx, eventkit.AppendRequest[string]{Stream: "room1", Value: msg}); err != nil {
			panic(err)
		}
	}
	read()
	if _, err := log.Append(ctx, eventkit.AppendRequest[string]{Stream: "room1", Value: "bye"}); err != nil {
		panic(err)
	}
	read()
}
```

| Output line | Why |
|---|---|
| `read hello`, `read how are you` | the first Read starts from the beginning |
| `read bye` | the second Read starts at "how are you", and `Advance` drops it |

## Item 3: Tell the other replicas with a Bus

A Bus delivers to every other subscribed Bus, and never back to its publisher. A `Hub` connects
`MemoryBus` values in one process, the way Redis connects replicas.

```go run
package main

import (
	"context"
	"fmt"

	"github.com/panyam/eventkit"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	log := eventkit.NewMemoryLog[string](eventkit.MemoryOptions{})
	hub := eventkit.NewHub[string]()
	done := make(chan struct{})

	var pos eventkit.Position
	replicaB, err := eventkit.NewMemoryBus(hub, func(ctx context.Context, stream, _ string) error {
		page, err := log.Read(ctx, eventkit.ReadRequest{Stream: stream, From: pos.Cursor, Limit: 10})
		if err != nil {
			return err
		}
		var fresh []eventkit.Entry[string]
		pos, fresh = eventkit.Advance(pos, page.Entries)
		for _, e := range fresh {
			fmt.Println("replica B got", e.Value)
		}
		close(done)
		return nil
	})
	if err != nil {
		panic(err)
	}
	replicaA, err := eventkit.NewMemoryBus(hub, func(context.Context, string, string) error { return nil })
	if err != nil {
		panic(err)
	}
	if err := replicaB.Subscribe(ctx, "room1"); err != nil {
		panic(err)
	}
	go replicaB.Run(ctx)
	go replicaA.Run(ctx)

	resp, err := log.Append(ctx, eventkit.AppendRequest[string]{Stream: "room1", Value: "hello"})
	if err != nil {
		panic(err)
	}
	if err := replicaA.Publish(ctx, "room1", resp.Cursor); err != nil {
		panic(err)
	}
	<-done
}
```

The Bus message is only a hint, and the Log has the data. Delivery is at most once, so a replica that
misses a message still catches up on its next Read.

## Item 4: Swap the backend, keep the code

Every backend implements `Log`, and the Redis one also gives a `Bus`.

| Backend | Log | Bus |
|---|---|---|
| one process | `eventkit.NewMemoryLog` | `eventkit.NewMemoryBus` on a `Hub` |
| Redis | `ekredis.NewLog` | `ekredis.NewBus` |
| Postgres, SQLite | `ekgorm.NewLog` | pair it with `ekredis.NewBus` |

## See also

- [Cursors](../concepts/cursors.md): IDs, cursors, `Advance` and `Truncated`
- [Overview](../../../../README.md): the package at a glance
