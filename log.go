package eventkit

import (
	"context"
	"errors"
	"strconv"
)

// Log is an append-only, cursored log split into named streams. A reader
// that has seen cursor C asks for everything after C and gets each later
// entry once, in append order, even when it reconnects to a different
// process sharing the same backend.
//
// Cursors are base-10 int64 strings, compared numerically ("100" sorts
// after "9"). The empty cursor sits before the first entry. Within a
// stream, cursors increase in append order. Minted cursors increase within a
// stream and never repeat; some backends share one counter across
// streams, and callers mustn't rely on that. A Log mints the cursor when
// AppendRequest.Cursor is empty; otherwise it stores the caller's cursor
// as given. Don't mix the two in one stream: a minted cursor can collide
// with a caller's.
//
// Every method takes a context and a request struct and returns a
// response struct (CONVENTIONS.md). The error is for storage failures
// only. Routine absence shows up in the response: an empty Latest, no
// entries, Truncated.
//
// Implementations are safe for concurrent use.
type Log[T any] interface {
	// Append adds one entry to a stream and returns its cursor.
	Append(ctx context.Context, req AppendRequest[T]) (AppendResponse, error)

	// Read returns up to Limit entries whose cursor is strictly greater
	// than After, oldest first. After == "" reads from the start of what
	// the stream retains.
	//
	// Next is the cursor to pass on the following Read: the last
	// returned entry's cursor, or Latest when nothing matched and the
	// stream has entries, or After unchanged when the stream is empty.
	//
	// Truncated is true when entries after After may have been removed
	// by eviction or Truncate, so the reader can't resume without a gap.
	// Backends may report it conservatively: a reader whose After equals
	// the newest removed cursor can see Truncated even though it missed
	// nothing.
	Read(ctx context.Context, req ReadRequest) (ReadResponse[T], error)

	// Tail returns the newest N entries of a stream, oldest first. It
	// returns fewer when the stream holds fewer, and none when N <= 0.
	Tail(ctx context.Context, req TailRequest) (TailResponse[T], error)

	// Latest returns the newest cursor in a stream, or "" when the
	// stream holds no entries.
	Latest(ctx context.Context, req LatestRequest) (LatestResponse, error)

	// Truncate removes entries whose cursor is <= Through. Through == ""
	// removes the whole stream. Removed may be approximate on backends
	// that can't count exactly.
	Truncate(ctx context.Context, req TruncateRequest) (TruncateResponse, error)

	// Wait blocks until the stream's newest cursor is greater than
	// After, then returns it. It returns ctx.Err() when ctx ends first.
	// A Wait that returns doesn't promise a Read will see the entry: a
	// Truncate can remove it in between.
	Wait(ctx context.Context, req WaitRequest) (WaitResponse, error)
}

// Entry is one stored value with its cursor.
type Entry[T any] struct {
	Cursor string
	Value  T
}

// AppendRequest gives the stream and the value. Cursor is optional: empty
// asks the Log to mint one.
type AppendRequest[T any] struct {
	Stream string
	Cursor string
	Value  T
}

// AppendResponse has the stored cursor, minted or the caller's.
type AppendResponse struct {
	Cursor string
}

// ReadRequest asks for entries after a cursor. Limit <= 0 reads one entry.
type ReadRequest struct {
	Stream string
	After  string
	Limit  int
}

// ReadResponse has a page of entries and the cursor to resume from.
type ReadResponse[T any] struct {
	Entries   []Entry[T]
	Next      string
	Truncated bool
}

// TailRequest asks for the newest N entries.
type TailRequest struct {
	Stream string
	N      int
}

// TailResponse has the newest entries, oldest first.
type TailResponse[T any] struct {
	Entries []Entry[T]
}

// LatestRequest gives a stream.
type LatestRequest struct {
	Stream string
}

// LatestResponse has the stream's newest cursor, or "".
type LatestResponse struct {
	Cursor string
}

// TruncateRequest removes entries through a cursor, or the whole stream
// when Through is "".
type TruncateRequest struct {
	Stream  string
	Through string
}

// TruncateResponse reports how many entries went.
type TruncateResponse struct {
	Removed int
}

// WaitRequest waits for an entry after a cursor.
type WaitRequest struct {
	Stream string
	After  string
}

// WaitResponse has the newest cursor once it passed After.
type WaitResponse struct {
	Latest string
}

// ErrBadCursor is returned when a cursor isn't a non-negative base-10
// integer.
var ErrBadCursor = errors.New("eventkit: cursor is not a non-negative base-10 integer")

// ParseCursor returns a cursor's numeric value. The empty cursor is 0.
func ParseCursor(c string) (int64, error) {
	if c == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(c, 10, 64)
	if err != nil || n < 0 {
		return 0, ErrBadCursor
	}
	return n, nil
}

// FormatCursor renders a cursor value.
func FormatCursor(n int64) string {
	return strconv.FormatInt(n, 10)
}
