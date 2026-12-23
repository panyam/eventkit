```mermaid
flowchart LR
  B[your backend] --> F["newLog(t, rules)"]
  F --> RL[conformance.RunLog<br/>25 subtests]
  B --> P["newPair(t, a, b)"]
  P --> RB[conformance.RunBus<br/>4 subtests]
```

| Suite | You supply | It checks |
|---|---|---|
| `conformance.RunLog` | a func returning an empty `Log[string]` with given `Rules` | IDs, cursors, Read, Truncate, Wait, Rules |
| `conformance.RunBus` | a func returning two connected Buses | delivery, self-drop, topics, Close |

Every backend in this repo runs both suites. The suites import only the standard library.

## Item 1: Return a fresh, empty Log that enforces the given Rules

Each subtest calls your function, some with `Rules` set. With a shared Log, one subtest would see
entries from another.

```go
package mylog

import (
	"testing"

	"github.com/panyam/eventkit"
	"github.com/panyam/eventkit/conformance"
)

func TestLogConformance(t *testing.T) {
	conformance.RunLog(t, func(t *testing.T, rules eventkit.Rules) eventkit.Log[string] {
		return eventkit.NewMemoryLog[string](eventkit.MemoryOptions{MaxPerStream: 50, Rules: rules})
	}, conformance.LogOptions{MaxPerStream: 50})
}
```

## Item 2: Tell the suite your cap

| `conformance.LogOptions` field | Set it to |
|---|---|
| `MaxPerStream` | the cap your Log was built with; 0 skips the eviction subtest |

Every backend supports every `Rules` value, so the suite runs all of them.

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
| `Read…`, `Ties…`, `CursorsCompareAsBytes` | the inclusive `From`, byte order, whole cursors per page |
| `Duplicate…`, `ConcurrentDuplicateID…` | the ID check, under concurrent Appends |
| `…Truncate…`, `EvictionMarksTruncated` | the floor and `Truncated` |
| `InOrder…`, `Unique…` | the `Rules` checks and their errors |
| `Wait…` | the Version, and wake-up on Append and on context end |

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
