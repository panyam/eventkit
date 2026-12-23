```mermaid
flowchart LR
  B[your backend] --> F["newLog(t)"]
  F --> RL[conformance.RunLog<br/>18 subtests]
  B --> P["newPair(t, a, b)"]
  P --> RB[conformance.RunBus<br/>4 subtests]
```

| Suite | You supply | It checks |
|---|---|---|
| `conformance.RunLog` | a func returning an empty `Log[string]` | cursors, Read, Tail, Truncate, Wait |
| `conformance.RunBus` | a func returning two connected Buses | delivery, self-drop, topics, Close |

Every backend in this repo runs both suites. The suites import only the standard library.

## Item 1: Return a fresh, empty Log for every subtest

Each subtest calls your function. With a shared Log, one subtest would see entries from another.

```go
package mylog

import (
	"testing"

	"github.com/panyam/eventkit"
	"github.com/panyam/eventkit/conformance"
)

func TestLogConformance(t *testing.T) {
	conformance.RunLog(t, func(t *testing.T) eventkit.Log[string] {
		return eventkit.NewMemoryLog[string](eventkit.MemoryOptions{MaxPerStream: 50})
	}, conformance.LogOptions{MaxPerStream: 50, AnyOrderCursors: true})
}
```

## Item 2: Tell the suite your cap and your cursor rules

| `conformance.LogOptions` field | Set it to |
|---|---|
| `MaxPerStream` | the cap your Log was built with; 0 skips the eviction subtest |
| `AnyOrderCursors` | true when caller cursors may arrive in any order |

A Redis Log needs increasing caller cursors, so it leaves `AnyOrderCursors` false.

## Item 3: Build two Buses on one backend for `RunBus`

The pair stands in for two replicas. Each gets the Handler the suite passes in.

```go
package mybus

import (
	"testing"

	"github.com/panyam/eventkit"
	"github.com/panyam/eventkit/conformance"
)

func TestBusConformance(t *testing.T) {
	conformance.RunBus(t, func(t *testing.T, a, b eventkit.Handler[string]) (eventkit.Bus[string], eventkit.Bus[string]) {
		hub := eventkit.NewHub[string]()
		ba, err := eventkit.NewMemoryBus(hub, a)
		if err != nil {
			t.Fatal(err)
		}
		bb, err := eventkit.NewMemoryBus(hub, b)
		if err != nil {
			t.Fatal(err)
		}
		return ba, bb
	})
}
```

## Item 4: Read the subtest name first when one fails

| Subtests named | Check in your backend |
|---|---|
| `Read…` | the strictly-after filter and `Next` |
| `Truncate…`, `EvictionMarksTruncated` | the floor and `Truncated` |
| `MintedCursors…`, `ConcurrentAppendsAllLand` | minting under concurrent Appends |
| `Wait…` | wake-up on Append and on context end |

## Item 5: Run the suites against a real server too

miniredis and SQLite run anywhere. A real server catches what they miss.

| Variable | Runs |
|---|---|
| `EVENTKIT_TEST_REDIS_ADDR` | the Redis suites against that server |
| `EVENTKIT_TEST_PG_DSN` | the gorm suites against that Postgres |
| `make testpg` | both, in Docker |

## See also

- `conformance.RunLog`, in the API reference
- [Cursors](../concepts/cursors.md)
