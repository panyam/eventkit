package eventkit

import (
	"context"
	"sync"
)

// CursorProvider mints cursors for a writer that sets
// AppendRequest.Cursor itself. Say two replicas write the same stream,
// each with its own counter. Both mint "1", and a reader resuming after
// "1" skips the second replica's first entry. So a provider's cursors
// must increase and never repeat across every writer of a stream.
//
//   - InProcessCursors counts per stream in memory. It works for one
//     writer, and it restarts at 1 when the process does.
//   - Int64IncrCursors uses a shared counter, such as a Redis INCR. It
//     works across replicas and restarts.
//   - A CursorProvidingStore mints on write, so the writer passes an
//     empty cursor and mints nothing.
type CursorProvider interface {
	// Next returns the next cursor for stream, as a base-10 integer.
	Next(ctx context.Context, stream string) (string, error)
}

// InProcessCursors is a per-stream in-memory counter. Each stream counts
// 1, 2, 3, … on its own. It's right for one writer per stream.
type InProcessCursors struct {
	mu       sync.Mutex
	counters map[string]int64
}

// NewInProcessCursors returns a provider with every stream at 0.
func NewInProcessCursors() *InProcessCursors {
	return &InProcessCursors{counters: map[string]int64{}}
}

// Next returns the stream's next counter value, starting at "1".
func (p *InProcessCursors) Next(_ context.Context, stream string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.counters[stream]++
	return FormatCursor(p.counters[stream]), nil
}

// Incrementer atomically increments a named counter and returns the new
// value. A Redis INCR, a SQL sequence or an etcd counter fits, so the
// core module needs no client library. go-redis's (*redis.Client).Incr
// adapts in one line.
type Incrementer interface {
	Incr(ctx context.Context, key string) (int64, error)
}

// Int64IncrCursors mints cursors from a shared Incrementer, one key per
// stream. With a counter shared across replicas, cursors increase and never
// repeat across every writer, and survive restarts.
type Int64IncrCursors struct {
	incr   Incrementer
	prefix string
}

// DefaultCursorKeyPrefix is the counter key prefix Int64IncrCursors uses
// when none is given. A stream's key is prefix + stream.
const DefaultCursorKeyPrefix = "events:cursor:"

// NewInt64IncrCursors returns a provider over incr. An empty keyPrefix
// uses DefaultCursorKeyPrefix.
func NewInt64IncrCursors(incr Incrementer, keyPrefix string) *Int64IncrCursors {
	if keyPrefix == "" {
		keyPrefix = DefaultCursorKeyPrefix
	}
	return &Int64IncrCursors{incr: incr, prefix: keyPrefix}
}

// Next returns Incr(prefix + stream) as a base-10 string.
func (p *Int64IncrCursors) Next(ctx context.Context, stream string) (string, error) {
	n, err := p.incr.Incr(ctx, p.prefix+stream)
	if err != nil {
		return "", err
	}
	return FormatCursor(n), nil
}

// CursorProvidingStore is an optional capability of a store: it mints
// cursors on write from its own sequence. Callers check for it with a
// type assertion, so a store without it keeps working, and the writer's
// CursorProvider mints instead.
//
// The answer is per stream, because one store can back many streams and
// only some may sit on a usable sequence. When ProvidesCursor(stream) is
// true, the writer appends with an empty cursor and takes the minted one
// from the response.
type CursorProvidingStore interface {
	// ProvidesCursor reports whether the store mints cursors for stream.
	// It must be cheap and free of side effects.
	ProvidesCursor(stream string) bool
}

// ProvidesCursor implements CursorProvidingStore. A Log mints whenever
// the cursor is empty, so the answer is always true.
func (l *MemoryLog[T]) ProvidesCursor(string) bool { return true }

var (
	_ CursorProvider       = (*InProcessCursors)(nil)
	_ CursorProvider       = (*Int64IncrCursors)(nil)
	_ CursorProvidingStore = (*MemoryLog[int])(nil)
)
