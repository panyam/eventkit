package eventkit

import (
	"context"
	"sync"
)

// MemoryLog is the in-process Log. Each stream keeps entries in append
// order, up to MaxPerStream, dropping the oldest past the cap. A process
// restart loses everything, so it suits one replica, tests, and the live
// tail in front of a durable store.
//
// Minted cursors come from one counter shared by every stream of the
// MemoryLog, so two streams never share a minted cursor.
type MemoryLog[T any] struct {
	mu      sync.Mutex
	streams map[string]*memStream[T]
	max     int
	seq     int64
}

type memStream[T any] struct {
	entries []memEntry[T]
	// floor is the newest cursor removed by eviction or Truncate. A Read
	// at or below it reports Truncated.
	floor    int64
	hasFloor bool
	// wake is closed and replaced on every Append, waking Waits.
	wake chan struct{}
}

type memEntry[T any] struct {
	cursor string
	n      int64
	value  T
}

// MemoryOptions configures a MemoryLog.
type MemoryOptions struct {
	// MaxPerStream caps the entries each stream keeps. 0 keeps them all.
	MaxPerStream int
}

// NewMemoryLog returns an empty MemoryLog.
func NewMemoryLog[T any](opts MemoryOptions) *MemoryLog[T] {
	return &MemoryLog[T]{streams: map[string]*memStream[T]{}, max: opts.MaxPerStream}
}

// streamLocked returns the named stream, creating it when create is set.
// It returns nil for a missing stream otherwise. Caller holds l.mu.
func (l *MemoryLog[T]) streamLocked(name string, create bool) *memStream[T] {
	s := l.streams[name]
	if s == nil && create {
		s = &memStream[T]{wake: make(chan struct{})}
		l.streams[name] = s
	}
	return s
}

// Append implements Log.
func (l *MemoryLog[T]) Append(_ context.Context, req AppendRequest[T]) (AppendResponse, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cursor := req.Cursor
	var n int64
	if cursor == "" {
		l.seq++
		n = l.seq
		cursor = FormatCursor(n)
	} else {
		var err error
		if n, err = ParseCursor(cursor); err != nil {
			return AppendResponse{}, err
		}
	}
	s := l.streamLocked(req.Stream, true)
	s.entries = append(s.entries, memEntry[T]{cursor: cursor, n: n, value: req.Value})
	if l.max > 0 && len(s.entries) > l.max {
		drop := len(s.entries) - l.max
		s.floor, s.hasFloor = s.entries[drop-1].n, true
		s.entries = append([]memEntry[T](nil), s.entries[drop:]...)
	}
	close(s.wake)
	s.wake = make(chan struct{})
	return AppendResponse{Cursor: cursor}, nil
}

// Read implements Log.
func (l *MemoryLog[T]) Read(_ context.Context, req ReadRequest) (ReadResponse[T], error) {
	after, err := ParseCursor(req.After)
	if err != nil {
		return ReadResponse[T]{}, err
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 1
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	out := ReadResponse[T]{Next: req.After}
	s := l.streamLocked(req.Stream, false)
	if s == nil {
		return out, nil
	}
	for _, e := range s.entries {
		if req.After != "" && e.n <= after {
			continue
		}
		out.Entries = append(out.Entries, Entry[T]{Cursor: e.cursor, Value: e.value})
		out.Next = e.cursor
		if len(out.Entries) >= limit {
			break
		}
	}
	if len(out.Entries) == 0 && len(s.entries) > 0 {
		out.Next = s.entries[len(s.entries)-1].cursor
	}
	out.Truncated = req.After != "" && s.hasFloor && after <= s.floor
	return out, nil
}

// Tail implements Log.
func (l *MemoryLog[T]) Tail(_ context.Context, req TailRequest) (TailResponse[T], error) {
	if req.N <= 0 {
		return TailResponse[T]{}, nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.streamLocked(req.Stream, false)
	if s == nil {
		return TailResponse[T]{}, nil
	}
	start := max(len(s.entries)-req.N, 0)
	out := make([]Entry[T], 0, len(s.entries)-start)
	for _, e := range s.entries[start:] {
		out = append(out, Entry[T]{Cursor: e.cursor, Value: e.value})
	}
	return TailResponse[T]{Entries: out}, nil
}

// Latest implements Log. It returns the cursor of the entry appended last.
func (l *MemoryLog[T]) Latest(_ context.Context, req LatestRequest) (LatestResponse, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.streamLocked(req.Stream, false)
	if s == nil || len(s.entries) == 0 {
		return LatestResponse{}, nil
	}
	return LatestResponse{Cursor: s.entries[len(s.entries)-1].cursor}, nil
}

// Truncate implements Log. It removes the leading run of entries whose
// cursor is <= Through, and stops at the first entry past it.
func (l *MemoryLog[T]) Truncate(_ context.Context, req TruncateRequest) (TruncateResponse, error) {
	through, err := ParseCursor(req.Through)
	if err != nil {
		return TruncateResponse{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.streamLocked(req.Stream, false)
	if s == nil {
		return TruncateResponse{}, nil
	}
	if req.Through == "" {
		removed := len(s.entries)
		s.entries, s.floor, s.hasFloor = nil, 0, false
		return TruncateResponse{Removed: removed}, nil
	}
	cut := 0
	for cut < len(s.entries) && s.entries[cut].n <= through {
		s.floor, s.hasFloor = s.entries[cut].n, true
		cut++
	}
	s.entries = append([]memEntry[T](nil), s.entries[cut:]...)
	return TruncateResponse{Removed: cut}, nil
}

// Wait implements Log.
func (l *MemoryLog[T]) Wait(ctx context.Context, req WaitRequest) (WaitResponse, error) {
	after, err := ParseCursor(req.After)
	if err != nil {
		return WaitResponse{}, err
	}
	for {
		l.mu.Lock()
		s := l.streamLocked(req.Stream, true)
		if n := len(s.entries); n > 0 && (req.After == "" || s.entries[n-1].n > after) {
			latest := s.entries[n-1].cursor
			l.mu.Unlock()
			return WaitResponse{Latest: latest}, nil
		}
		wake := s.wake
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return WaitResponse{}, ctx.Err()
		case <-wake:
		}
	}
}

var _ Log[int] = (*MemoryLog[int])(nil)
