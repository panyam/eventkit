package eventkit

import (
	"context"
	"sort"
	"sync"
)

// MemoryLog is the in-process Log. Each stream keeps entries in cursor
// order, up to MaxPerStream, dropping the lowest cursors past the cap. A
// process restart loses everything, so it suits one replica, tests, and
// the live tail in front of a durable store.
//
// Minted cursors count 1, 2, 3, … per stream through EncodeUint64.
type MemoryLog[T any] struct {
	mu      sync.Mutex
	streams map[string]*memStream[T]
	max     int
	rules   Rules
}

type memStream[T any] struct {
	// entries are sorted by cursor. Equal cursors keep append order.
	entries []Entry[T]
	// ids maps each kept entry's ID to its cursor.
	ids     map[string]string
	version int64
	mint    uint64
	// top is the highest cursor the stream has held, kept through
	// eviction and Truncate.
	top    string
	hasTop bool
	// floor is the highest cursor removed by eviction or Truncate. A Read
	// from at or below it reports Truncated.
	floor    string
	hasFloor bool
	// wake is closed and replaced on every Append, waking Waits.
	wake chan struct{}
}

// MemoryOptions configures a MemoryLog.
type MemoryOptions struct {
	// MaxPerStream caps the entries each stream keeps. 0 keeps them all.
	MaxPerStream int

	// Rules are the cursor checks Append runs.
	Rules Rules
}

// NewMemoryLog returns an empty MemoryLog.
func NewMemoryLog[T any](opts MemoryOptions) *MemoryLog[T] {
	return &MemoryLog[T]{streams: map[string]*memStream[T]{}, max: opts.MaxPerStream, rules: opts.Rules}
}

// Rules implements Log.
func (l *MemoryLog[T]) Rules() Rules { return l.rules }

// streamLocked returns the named stream, creating it when create is set.
// It returns nil for a missing stream otherwise. Caller holds l.mu.
func (l *MemoryLog[T]) streamLocked(name string, create bool) *memStream[T] {
	s := l.streams[name]
	if s == nil && create {
		s = &memStream[T]{ids: map[string]string{}, wake: make(chan struct{})}
		l.streams[name] = s
	}
	return s
}

// lowerBound returns the index of the first entry with a cursor >= c.
func (s *memStream[T]) lowerBound(c string) int {
	return sort.Search(len(s.entries), func(i int) bool { return s.entries[i].Cursor >= c })
}

// upperBound returns the index of the first entry with a cursor > c.
func (s *memStream[T]) upperBound(c string) int {
	return sort.Search(len(s.entries), func(i int) bool { return s.entries[i].Cursor > c })
}

// raiseFloor records c as removed when it is above the current floor.
func (s *memStream[T]) raiseFloor(c string) {
	if !s.hasFloor || c > s.floor {
		s.floor, s.hasFloor = c, true
	}
}

// Append implements Log.
func (l *MemoryLog[T]) Append(_ context.Context, req AppendRequest[T]) (AppendResponse, error) {
	if err := CheckAppend(req); err != nil {
		return AppendResponse{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.streamLocked(req.Stream, true)
	if c, ok := s.ids[req.ID]; ok && req.ID != "" {
		return AppendResponse{ID: req.ID, Cursor: c, Duplicate: true}, nil
	}
	id, cursor, mint := req.ID, req.Cursor, s.mint
	if id == "" {
		id = NewID()
	}
	if cursor == "" {
		mint++
		cursor = EncodeUint64(mint)
	}
	if l.rules.InOrder && s.hasTop && cursor < s.top {
		return AppendResponse{}, ErrCursorOutOfOrder
	}
	if l.rules.Unique {
		if i := s.lowerBound(cursor); i < len(s.entries) && s.entries[i].Cursor == cursor {
			return AppendResponse{}, ErrCursorTaken
		}
	}
	at := s.upperBound(cursor)
	s.entries = append(s.entries, Entry[T]{})
	copy(s.entries[at+1:], s.entries[at:])
	s.entries[at] = Entry[T]{ID: id, Cursor: cursor, Value: req.Value}
	s.ids[id] = cursor
	s.mint = mint
	s.version++
	if !s.hasTop || cursor > s.top {
		s.top, s.hasTop = cursor, true
	}
	if l.max > 0 && len(s.entries) > l.max {
		drop := len(s.entries) - l.max
		for _, e := range s.entries[:drop] {
			delete(s.ids, e.ID)
		}
		s.raiseFloor(s.entries[drop-1].Cursor)
		s.entries = append([]Entry[T](nil), s.entries[drop:]...)
	}
	close(s.wake)
	s.wake = make(chan struct{})
	return AppendResponse{ID: id, Cursor: cursor}, nil
}

// Read implements Log.
func (l *MemoryLog[T]) Read(_ context.Context, req ReadRequest) (ReadResponse[T], error) {
	if err := CheckCursor(req.From); err != nil {
		return ReadResponse[T]{}, err
	}
	limit := max(req.Limit, 1)
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.streamLocked(req.Stream, false)
	if s == nil {
		return ReadResponse[T]{}, nil
	}
	out := ReadResponse[T]{Version: s.version}
	counted := 0
	for _, e := range s.entries[s.lowerBound(req.From):] {
		if counted >= limit && e.Cursor != out.Entries[len(out.Entries)-1].Cursor {
			break
		}
		out.Entries = append(out.Entries, e)
		if req.From == "" || e.Cursor != req.From {
			counted++
		}
	}
	out.Truncated = req.From != "" && s.hasFloor && req.From <= s.floor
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
	return TailResponse[T]{Entries: append([]Entry[T](nil), s.entries[start:]...)}, nil
}

// Latest implements Log.
func (l *MemoryLog[T]) Latest(_ context.Context, req LatestRequest) (LatestResponse, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.streamLocked(req.Stream, false)
	if s == nil || len(s.entries) == 0 {
		return LatestResponse{}, nil
	}
	return LatestResponse{Cursor: s.entries[len(s.entries)-1].Cursor}, nil
}

// Truncate implements Log.
func (l *MemoryLog[T]) Truncate(_ context.Context, req TruncateRequest) (TruncateResponse, error) {
	if err := CheckCursor(req.Through); err != nil {
		return TruncateResponse{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.streamLocked(req.Stream, false)
	if s == nil {
		return TruncateResponse{}, nil
	}
	cut := len(s.entries)
	if req.Through != "" {
		cut = s.upperBound(req.Through)
	}
	if cut == 0 {
		return TruncateResponse{}, nil
	}
	for _, e := range s.entries[:cut] {
		delete(s.ids, e.ID)
	}
	if req.Through == "" {
		s.raiseFloor(s.top)
	} else {
		s.raiseFloor(s.entries[cut-1].Cursor)
	}
	s.entries = append([]Entry[T](nil), s.entries[cut:]...)
	return TruncateResponse{Removed: cut}, nil
}

// Wait implements Log.
func (l *MemoryLog[T]) Wait(ctx context.Context, req WaitRequest) (WaitResponse, error) {
	for {
		l.mu.Lock()
		s := l.streamLocked(req.Stream, true)
		if s.version > req.After {
			v := s.version
			l.mu.Unlock()
			return WaitResponse{Version: v}, nil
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
