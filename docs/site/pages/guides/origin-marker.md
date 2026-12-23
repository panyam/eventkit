```mermaid
sequenceDiagram
  participant A as Bus on replica A
  participant R as Redis channel
  participant B as Bus on replica B
  A->>R: PUBLISH "a1|hello"
  R-->>A: "a1|hello"
  Note over A: origin a1 is mine, drop
  R-->>B: "a1|hello"
  Note over B: strip a1, run handler
```

| Part | Job |
|---|---|
| origin | a random ID per Bus, from `NewOriginID` |
| frame | the default body, `origin\|payload` |
| `ekredis.OriginMarker` | stores the origin inside the value instead |
| `Bus.Origin` | returns this Bus's origin |

## Item 1: Handle the event locally, then publish

The Bus drops its own message on receive.

| Replica | Handler runs for its own publish |
|---|---|
| publisher | no |
| every other subscriber | yes |

## Item 2: Keep the default frame unless the payload format matters

A consumer outside eventkit sees `a1|{"text":"hello"}` on the channel.

| `BusOptions.Marker` | Body on the channel |
|---|---|
| nil | `<origin>\|<encoded value>` |
| set | the encoded value, with the origin inside it |

## Item 3: Put the origin in a metadata field with an `OriginMarker`

`Stamp` adds it, `Origin` reads it, and `Strip` removes it before the handler runs.

```go
package chat

import ekredis "github.com/panyam/eventkit/redis"

type Event struct {
	Text string            `json:"text"`
	Meta map[string]string `json:"meta,omitempty"`
}

const originKey = "origin"

type metaMarker struct{}

var _ ekredis.OriginMarker[Event] = metaMarker{}

func (metaMarker) Stamp(e Event, origin string) Event {
	meta := make(map[string]string, len(e.Meta)+1)
	for k, v := range e.Meta {
		meta[k] = v
	}
	meta[originKey] = origin
	e.Meta = meta
	return e
}

func (metaMarker) Origin(e Event) string { return e.Meta[originKey] }

func (metaMarker) Strip(e Event) Event {
	if _, ok := e.Meta[originKey]; !ok {
		return e
	}
	meta := make(map[string]string, len(e.Meta))
	for k, v := range e.Meta {
		if k != originKey {
			meta[k] = v
		}
	}
	e.Meta = meta
	return e
}
```

## Item 4: Copy shared maps in `Stamp` and `Strip`

The caller still holds the published value.

| Method | Must not |
|---|---|
| `Stamp` | write into the caller's map or slice |
| `Strip` | leave the origin where the handler can see it |

## Item 5: Read the Log to catch up, since delivery is at most once

Say a replica misses a message. Its next Read returns the entry anyway.

## See also

- [Get started](../get-started/index.md)
- `ekredis.BusOptions`, in the API reference
