package eventkit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
)

// Log is an append-only log split into named streams. Each entry has an
// ID and a cursor, and the two do different jobs.
//
// The ID tells entries apart. It is unique within a stream. The writer
// picks it, or the Log mints one when AppendRequest.ID is empty. An
// Append with an ID the stream still holds stores nothing and returns the
// stored entry, so a writer can retry an Append that timed out. Once an
// entry is evicted or truncated, its ID can come back as a new entry.
//
// The cursor orders the stream. Cursors compare as bytes, and ties are
// allowed. The writer picks it, or a layer above the Log does, or the Log
// mints one when AppendRequest.Cursor is empty. Entries with equal
// cursors keep their append order. EncodeUint64 and EncodeTime build
// cursors whose byte order matches their numeric order.
//
// A Read returns entries at or after a cursor. A reader resumes from the
// last cursor it read and drops the IDs it already saw there. Advance
// does that bookkeeping. Ties then come back as duplicates the reader
// drops, and none are lost.
//
// A reader misses an entry that arrives with a cursor below its position.
// A Log with Rules.InOrder rejects such an Append. Without it, a writer
// layer with skewed clocks resumes from a cursor some way back and drops
// what it has seen. An entry later than that window is missed.
//
// Neither an ID nor a cursor may contain a NUL byte.
//
// Every method takes a context and a request struct and returns a
// response struct (CONVENTIONS.md). The error is for storage failures and
// rejected Appends. Routine absence shows up in the response: an empty
// Latest, no entries, Truncated.
//
// Implementations are safe for concurrent use.
type Log[T any] interface {
	// Append adds one entry to a stream. It returns ErrCursorOutOfOrder
	// or ErrCursorTaken when the cursor breaks the Log's Rules, and
	// ErrBadCursor or ErrBadID for a NUL byte.
	Append(ctx context.Context, req AppendRequest[T]) (AppendResponse, error)

	// Read returns entries whose cursor is at or after From, in cursor
	// order. From == "" reads from the start of what the stream keeps.
	//
	// Limit caps the entries with a cursor after From. Every entry at
	// From comes back on top of that, and a page never ends partway
	// through one cursor's entries. A reader at From therefore gets past
	// it once something newer exists.
	//
	// Truncated is true when entries at or after From may have been
	// removed by eviction or Truncate, so the reader can't resume
	// without a gap.
	Read(ctx context.Context, req ReadRequest) (ReadResponse[T], error)

	// Tail returns the newest N entries of a stream in cursor order. It
	// returns fewer when the stream holds fewer, and none when N <= 0.
	Tail(ctx context.Context, req TailRequest) (TailResponse[T], error)

	// Latest returns the highest cursor in a stream, or "" when the
	// stream holds no entries.
	Latest(ctx context.Context, req LatestRequest) (LatestResponse, error)

	// Truncate removes entries whose cursor is <= Through. Through == ""
	// removes every entry in the stream. Either way the stream keeps its
	// Version and its highest cursor. A reader holding an old cursor
	// then sees Truncated, and Rules.InOrder still applies.
	Truncate(ctx context.Context, req TruncateRequest) (TruncateResponse, error)

	// Wait blocks until the stream's Version passes After, then returns
	// the Version. It returns ctx.Err() when ctx ends first. Every Append
	// raises the Version, so an entry with a cursor below the reader's
	// position wakes it too.
	Wait(ctx context.Context, req WaitRequest) (WaitResponse, error)

	// Rules returns the cursor rules this Log enforces.
	Rules() Rules
}

// Rules are the checks a Log runs on a writer's cursor. A backend takes
// them as an option. Minted cursors increase within a stream, so they
// meet both rules unless the stream mixes minted and writer cursors.
type Rules struct {
	// InOrder rejects a cursor below the highest the stream has held,
	// with ErrCursorOutOfOrder. Readers then never miss an entry.
	InOrder bool

	// Unique rejects a cursor the stream already holds, with
	// ErrCursorTaken. Ties can't happen then.
	Unique bool
}

// Entry is one stored value with its ID and cursor.
type Entry[T any] struct {
	ID     string
	Cursor string
	Value  T
}

// AppendRequest gives the stream and the value. An empty ID or Cursor
// asks the Log to mint one.
type AppendRequest[T any] struct {
	Stream string
	ID     string
	Cursor string
	Value  T
}

// AppendResponse has the stored entry's ID and cursor. Duplicate is true
// when the stream already held the ID. The Log stored nothing then, and
// ID and Cursor are the earlier entry's.
type AppendResponse struct {
	ID        string
	Cursor    string
	Duplicate bool
}

// ReadRequest asks for entries at or after From. Limit <= 0 means 1.
type ReadRequest struct {
	Stream string
	From   string
	Limit  int
}

// ReadResponse has a page of entries. Version is the stream's Version
// when the Read began, for a following Wait.
type ReadResponse[T any] struct {
	Entries   []Entry[T]
	Version   int64
	Truncated bool
}

// TailRequest asks for the newest N entries.
type TailRequest struct {
	Stream string
	N      int
}

// TailResponse has the newest entries in cursor order.
type TailResponse[T any] struct {
	Entries []Entry[T]
}

// LatestRequest gives a stream.
type LatestRequest struct {
	Stream string
}

// LatestResponse has the stream's highest cursor, or "".
type LatestResponse struct {
	Cursor string
}

// TruncateRequest removes entries through a cursor, or every entry when
// Through is "".
type TruncateRequest struct {
	Stream  string
	Through string
}

// TruncateResponse reports how many entries went.
type TruncateResponse struct {
	Removed int
}

// WaitRequest waits for the stream's Version to pass After. A Version
// comes from ReadResponse or an earlier WaitResponse. A stream nobody
// has appended to has Version 0.
type WaitRequest struct {
	Stream string
	After  int64
}

// WaitResponse has the stream's Version once it passed After.
type WaitResponse struct {
	Version int64
}

var (
	// ErrCursorOutOfOrder is returned by Append on a Log with
	// Rules.InOrder when the cursor is below the stream's highest.
	ErrCursorOutOfOrder = errors.New("eventkit: cursor is below the stream's highest")

	// ErrCursorTaken is returned by Append on a Log with Rules.Unique
	// when the stream already holds the cursor.
	ErrCursorTaken = errors.New("eventkit: cursor is already in the stream")

	// ErrBadCursor is returned when a cursor contains a NUL byte.
	ErrBadCursor = errors.New("eventkit: cursor contains a NUL byte")

	// ErrBadID is returned when an ID contains a NUL byte.
	ErrBadID = errors.New("eventkit: ID contains a NUL byte")
)

// CheckAppend returns ErrBadCursor or ErrBadID when the request's cursor
// or ID contains a NUL byte. Backends call it first in Append.
func CheckAppend[T any](req AppendRequest[T]) error {
	if err := CheckCursor(req.Cursor); err != nil {
		return err
	}
	if strings.IndexByte(req.ID, 0) >= 0 {
		return ErrBadID
	}
	return nil
}

// CheckCursor returns ErrBadCursor when c contains a NUL byte.
func CheckCursor(c string) error {
	if strings.IndexByte(c, 0) >= 0 {
		return ErrBadCursor
	}
	return nil
}

// NewID returns a random 16-byte hex string. Backends mint entry IDs with
// it, so a minted ID needs no shared counter.
func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// Position is where a reader resumes: the last cursor it read, and the
// IDs it saw at that cursor.
type Position struct {
	Cursor string
	Seen   []string
}

// Advance drops the entries a reader at p already saw. It returns the
// rest with the reader's new Position. Pass the new Position's Cursor as
// the next ReadRequest.From.
//
// Advance tracks ties at one cursor. A reader that resumes from a cursor
// further back, to cover late entries, keeps its own set of seen IDs.
// Entries below p.Cursor pass through and leave the Position alone.
func Advance[T any](p Position, entries []Entry[T]) (Position, []Entry[T]) {
	seen := make(map[string]bool, len(p.Seen))
	for _, id := range p.Seen {
		seen[id] = true
	}
	next := Position{Cursor: p.Cursor, Seen: append([]string(nil), p.Seen...)}
	var out []Entry[T]
	for _, e := range entries {
		if e.Cursor == next.Cursor && seen[e.ID] {
			continue
		}
		out = append(out, e)
		switch {
		case e.Cursor > next.Cursor:
			next.Cursor, next.Seen = e.Cursor, []string{e.ID}
			seen = map[string]bool{e.ID: true}
		case e.Cursor == next.Cursor:
			next.Seen = append(next.Seen, e.ID)
			seen[e.ID] = true
		}
	}
	return next, out
}
