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
  R->>L: Read after its last cursor
  L-->>R: entry 1, Next = 1
```

| Part | Job |
|---|---|
| `Log` | stores each stream's entries under increasing cursors |
| `Bus` | tells other replicas that a stream changed |
| cursor | a base-10 integer string; reads return entries after it |
| backend | memory, Redis or SQL; same API on each |

## Item 1: Install the core first

The core module has no dependencies. Add a satellite when you need a shared backend.

```bash
go get github.com/panyam/eventkit         # Log, Bus, memory backends
go get github.com/panyam/eventkit/redis   # Redis Streams and pubsub
go get github.com/panyam/eventkit/gorm    # Postgres or SQLite
```

## Item 2: Append, then read after a cursor

A reader keeps the last cursor it saw. Each Read returns what came after it, and `Next` for the
following Read.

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

	for _, msg := range []string{"hello", "how are you", "bye"} {
		resp, err := log.Append(ctx, eventkit.AppendRequest[string]{Stream: "room1", Value: msg})
		if err != nil {
			panic(err)
		}
		fmt.Println("appended", resp.Cursor, msg)
	}

	page, err := log.Read(ctx, eventkit.ReadRequest{Stream: "room1", After: "1", Limit: 10})
	if err != nil {
		panic(err)
	}
	for _, e := range page.Entries {
		fmt.Println("read", e.Cursor, e.Value)
	}
	fmt.Println("next", page.Next)
}
```

| Output line | Why |
|---|---|
| `appended 1 hello` … `appended 3 bye` | the Log mints cursors in append order |
| `read 2 how are you`, `read 3 bye` | Read is strictly after `"1"` |
| `next 3` | the last returned cursor |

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

	lastSeen := ""
	replicaB, err := eventkit.NewMemoryBus(hub, func(ctx context.Context, stream, _ string) error {
		page, err := log.Read(ctx, eventkit.ReadRequest{Stream: stream, After: lastSeen, Limit: 10})
		if err != nil {
			return err
		}
		for _, e := range page.Entries {
			fmt.Println("replica B got", e.Cursor, e.Value)
		}
		lastSeen = page.Next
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

- [Cursors](../concepts/cursors.md): what `Next` and `Truncated` mean
- [Overview](../../../../README.md): the package at a glance
