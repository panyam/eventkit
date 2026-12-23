// Package conformance holds the test suites every Log and Bus backend
// runs. A backend's own _test.go calls RunLog or RunBus with a
// constructor, so memory, Redis and SQL backends agree on one contract.
package conformance

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/panyam/eventkit"
)

// LogOptions describes the backend under test.
type LogOptions struct {
	// MaxPerStream is the cap the Log was built with, or 0 when it
	// doesn't evict by count. The eviction subtest skips at 0.
	MaxPerStream int
}

// NewLogFunc returns an empty Log that enforces rules.
type NewLogFunc func(t *testing.T, rules eventkit.Rules) eventkit.Log[string]

// RunLog runs the Log suite. newLog is called once or more per subtest,
// with the rules that subtest needs.
func RunLog(t *testing.T, newLog NewLogFunc, opts LogOptions) {
	t.Helper()
	plain := func(t *testing.T) eventkit.Log[string] { return newLog(t, eventkit.Rules{}) }

	t.Run("ReadOnEmptyStreamReturnsNothing", func(t *testing.T) {
		resp := mustRead(t, plain(t), "s", "", 10)
		eq(t, len(resp.Entries), 0, "entries")
		eq(t, resp.Version, int64(0), "Version")
		eq(t, resp.Truncated, false, "Truncated")
	})

	t.Run("MintsIDAndCursorWhenEmpty", func(t *testing.T) {
		l := plain(t)
		a := mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Value: "v1"})
		b := mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Value: "v2"})
		if a.ID == "" || a.Cursor == "" || a.ID == b.ID {
			t.Fatalf("minted %+v then %+v", a, b)
		}
		if b.Cursor <= a.Cursor {
			t.Fatalf("minted cursor %q after %q", b.Cursor, a.Cursor)
		}
		eq(t, ids(mustRead(t, l, "s", "", 10).Entries), a.ID+","+b.ID, "ids")
	})

	t.Run("ReadFromIsInclusive", func(t *testing.T) {
		l := plain(t)
		appendN(t, l, "s", 5)
		resp := mustRead(t, l, "s", c(3), 10)
		eq(t, values(resp.Entries), "e3,e4,e5", "values")
		eq(t, resp.Version, int64(5), "Version")
		eq(t, resp.Truncated, false, "Truncated")
	})

	t.Run("CursorsCompareAsBytes", func(t *testing.T) {
		l := plain(t)
		for _, cur := range []string{"b", "a", "ba", c(10), c(9)} {
			mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: cur, Value: cur})
		}
		eq(t, values(mustRead(t, l, "s", "", 10).Entries), c(9)+","+c(10)+",a,b,ba", "order")
	})

	t.Run("TiesKeepAppendOrder", func(t *testing.T) {
		l := plain(t)
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", ID: "z", Cursor: c(1), Value: "first"})
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", ID: "a", Cursor: c(1), Value: "second"})
		eq(t, values(mustRead(t, l, "s", c(1), 10).Entries), "first,second", "values at the tie")
	})

	t.Run("ReadNeverSplitsACursor", func(t *testing.T) {
		l := plain(t)
		for i, cur := range []uint64{1, 1, 1, 2, 3} {
			mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", ID: "id" + strconv.Itoa(i), Cursor: c(cur), Value: "e" + strconv.Itoa(i)})
		}
		eq(t, values(mustRead(t, l, "s", "", 1).Entries), "e0,e1,e2", "Limit 1 from the start")
		eq(t, values(mustRead(t, l, "s", c(1), 1).Entries), "e0,e1,e2,e3", "entries at From don't count")
		eq(t, values(mustRead(t, l, "s", c(2), 1).Entries), "e3,e4", "Limit 1 from 2")
		eq(t, values(mustRead(t, l, "s", c(9), 10).Entries), "", "From past the top")
	})

	t.Run("ReadLimitClamps", func(t *testing.T) {
		l := plain(t)
		appendN(t, l, "s", 5)
		eq(t, values(mustRead(t, l, "s", "", 2).Entries), "e1,e2", "Limit 2")
		eq(t, values(mustRead(t, l, "s", "", 0).Entries), "e1", "Limit 0 reads one")
	})

	t.Run("DuplicateIDReturnsTheStoredEntry", func(t *testing.T) {
		l := plain(t)
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", ID: "x", Cursor: c(1), Value: "v1"})
		resp := mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", ID: "x", Cursor: c(2), Value: "v2"})
		eq(t, resp, eventkit.AppendResponse{ID: "x", Cursor: c(1), Duplicate: true}, "duplicate Append")
		read := mustRead(t, l, "s", "", 10)
		eq(t, values(read.Entries), "v1", "values")
		eq(t, read.Version, int64(1), "a duplicate doesn't raise Version")
	})

	t.Run("LatestReportsHighestCursor", func(t *testing.T) {
		l := plain(t)
		eq(t, mustLatest(t, l, "s"), "", "Latest on empty stream")
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(2), Value: "e2"})
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(1), Value: "e1"})
		eq(t, mustLatest(t, l, "s"), c(2), "Latest")
	})

	t.Run("TailReturnsNewestInCursorOrder", func(t *testing.T) {
		l := plain(t)
		appendN(t, l, "s", 5)
		eq(t, values(mustTail(t, l, "s", 3)), "e3,e4,e5", "Tail 3")
		eq(t, values(mustTail(t, l, "s", 10)), "e1,e2,e3,e4,e5", "Tail past size")
		eq(t, len(mustTail(t, l, "s", 0)), 0, "Tail 0")
		eq(t, len(mustTail(t, l, "s", -1)), 0, "Tail -1")
		eq(t, len(mustTail(t, l, "none", 3)), 0, "Tail on empty stream")
	})

	t.Run("StreamsAreIsolated", func(t *testing.T) {
		l := plain(t)
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "a", ID: "x", Cursor: c(1), Value: "a1"})
		resp := mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "b", ID: "x", Cursor: c(1), Value: "b1"})
		eq(t, resp.Duplicate, false, "same ID in another stream is new")
		eq(t, values(mustRead(t, l, "a", "", 10).Entries), "a1", "Read a")
		eq(t, values(mustTail(t, l, "b", 10)), "b1", "Tail b")
		eq(t, mustRead(t, l, "a", "", 10).Version, int64(1), "Version a")
	})

	t.Run("TruncateThroughCursor", func(t *testing.T) {
		l := plain(t)
		appendN(t, l, "s", 5)
		resp, err := l.Truncate(t.Context(), eventkit.TruncateRequest{Stream: "s", Through: c(3)})
		if err != nil {
			t.Fatal(err)
		}
		eq(t, resp.Removed, 3, "Removed")
		eq(t, values(mustTail(t, l, "s", 10)), "e4,e5", "left")
		eq(t, mustRead(t, l, "s", c(1), 10).Truncated, true, "Read from below the cut")
		eq(t, mustRead(t, l, "s", c(3), 10).Truncated, true, "Read from the cut")
		eq(t, mustRead(t, l, "s", c(4), 10).Truncated, false, "Read from above the cut")
	})

	t.Run("WholeTruncateMarksTruncated", func(t *testing.T) {
		l := plain(t)
		appendN(t, l, "s", 5)
		resp, err := l.Truncate(t.Context(), eventkit.TruncateRequest{Stream: "s"})
		if err != nil {
			t.Fatal(err)
		}
		eq(t, resp.Removed, 5, "Removed")
		eq(t, mustLatest(t, l, "s"), "", "Latest")
		old := mustRead(t, l, "s", c(2), 10)
		eq(t, len(old.Entries), 0, "entries from an old cursor")
		eq(t, old.Truncated, true, "Read from an old cursor")
		eq(t, mustRead(t, l, "s", "", 10).Truncated, false, "Read from the start")
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(6), Value: "e6"})
		eq(t, mustRead(t, l, "s", "", 10).Version, int64(6), "Version survives Truncate")
	})

	t.Run("TruncatedIDCanComeBack", func(t *testing.T) {
		l := plain(t)
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", ID: "x", Cursor: c(1), Value: "v1"})
		if _, err := l.Truncate(t.Context(), eventkit.TruncateRequest{Stream: "s"}); err != nil {
			t.Fatal(err)
		}
		resp := mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", ID: "x", Cursor: c(2), Value: "v2"})
		eq(t, resp.Duplicate, false, "Duplicate")
		eq(t, values(mustRead(t, l, "s", "", 10).Entries), "v2", "values")
	})

	t.Run("EvictionMarksTruncated", func(t *testing.T) {
		if opts.MaxPerStream <= 0 {
			t.Skip("backend doesn't evict by count")
		}
		l := plain(t)
		appendN(t, l, "s", opts.MaxPerStream+5)
		eq(t, mustRead(t, l, "s", c(1), 100).Truncated, true, "Read from an evicted cursor")
		eq(t, mustRead(t, l, "s", c(6), 100).Truncated, false, "Read from the oldest kept cursor")
		eq(t, len(mustTail(t, l, "s", 1000)), opts.MaxPerStream, "entries kept")
		eq(t, mustLatest(t, l, "s"), c(uint64(opts.MaxPerStream+5)), "Latest")
	})

	t.Run("WaitReturnsAtOnceWhenBehind", func(t *testing.T) {
		l := plain(t)
		appendN(t, l, "s", 2)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		resp, err := l.Wait(ctx, eventkit.WaitRequest{Stream: "s", After: 1})
		if err != nil {
			t.Fatal(err)
		}
		eq(t, resp.Version, int64(2), "Version")
	})

	t.Run("WaitWakesOnALateAppend", func(t *testing.T) {
		l := plain(t)
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(5), Value: "e5"})
		read := mustRead(t, l, "s", c(5), 10)
		got := make(chan string, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		go func() {
			resp, err := l.Wait(ctx, eventkit.WaitRequest{Stream: "s", After: read.Version})
			if err != nil {
				got <- "error: " + err.Error()
				return
			}
			got <- strconv.FormatInt(resp.Version, 10)
		}()
		time.Sleep(50 * time.Millisecond)
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(3), Value: "e3"})
		eq(t, <-got, "2", "Wait result")
		eq(t, values(mustRead(t, l, "s", c(2), 10).Entries), "e3,e5", "a reader resuming from further back")
	})

	t.Run("WaitEndsWithContext", func(t *testing.T) {
		l := plain(t)
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		_, err := l.Wait(ctx, eventkit.WaitRequest{Stream: "s"})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Wait error = %v, want DeadlineExceeded", err)
		}
	})

	t.Run("ConcurrentAppendsAllLand", func(t *testing.T) {
		l := plain(t)
		const n = 100
		var wg sync.WaitGroup
		errs := make(chan error, n)
		for i := range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req := eventkit.AppendRequest[string]{Stream: "s", Value: "e" + strconv.Itoa(i)}
				if _, err := l.Append(context.Background(), req); err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		want := n
		if opts.MaxPerStream > 0 && opts.MaxPerStream < n {
			want = opts.MaxPerStream
		}
		eq(t, len(mustTail(t, l, "s", n+10)), want, "entries")
	})

	t.Run("ConcurrentDuplicateIDStoresOnce", func(t *testing.T) {
		l := plain(t)
		const n = 20
		var wg sync.WaitGroup
		var fresh atomic.Int32
		errs := make(chan error, n)
		for i := range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := l.Append(context.Background(), eventkit.AppendRequest[string]{Stream: "s", ID: "x", Cursor: c(uint64(i + 1)), Value: "v"})
				if err != nil {
					errs <- err
					return
				}
				if !resp.Duplicate {
					fresh.Add(1)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		eq(t, fresh.Load(), int32(1), "Appends that weren't duplicates")
		eq(t, len(mustTail(t, l, "s", n)), 1, "entries")
	})

	t.Run("RulesReportsOptions", func(t *testing.T) {
		for _, r := range []eventkit.Rules{{}, {InOrder: true}, {Unique: true}, {InOrder: true, Unique: true}} {
			eq(t, newLog(t, r).Rules(), r, "Rules")
		}
	})

	t.Run("InOrderRejectsALowerCursor", func(t *testing.T) {
		l := newLog(t, eventkit.Rules{InOrder: true})
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(2), Value: "e2"})
		mustFail(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(1), Value: "e1"}, eventkit.ErrCursorOutOfOrder)
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(2), Value: "tie"})
		if _, err := l.Truncate(t.Context(), eventkit.TruncateRequest{Stream: "s"}); err != nil {
			t.Fatal(err)
		}
		mustFail(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(1), Value: "e1"}, eventkit.ErrCursorOutOfOrder)
		eq(t, mustRead(t, l, "s", "", 10).Version, int64(2), "rejected Appends don't raise Version")
	})

	t.Run("UniqueRejectsATakenCursor", func(t *testing.T) {
		l := newLog(t, eventkit.Rules{Unique: true})
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(2), Value: "e2"})
		mustFail(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(2), Value: "again"}, eventkit.ErrCursorTaken)
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(1), Value: "e1"})
		eq(t, values(mustRead(t, l, "s", "", 10).Entries), "e1,e2", "values")
	})

	t.Run("InOrderAndUniqueRejectAtOrBelowTheTop", func(t *testing.T) {
		l := newLog(t, eventkit.Rules{InOrder: true, Unique: true})
		appendN(t, l, "s", 2)
		mustFail(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(2), Value: "x"}, eventkit.ErrCursorTaken)
		mustFail(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(1), Value: "x"}, eventkit.ErrCursorOutOfOrder)
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: c(3), Value: "e3"})
	})

	t.Run("NULIsRejected", func(t *testing.T) {
		l := plain(t)
		mustFail(t, l, eventkit.AppendRequest[string]{Stream: "s", Cursor: "a\x00b", Value: "x"}, eventkit.ErrBadCursor)
		mustFail(t, l, eventkit.AppendRequest[string]{Stream: "s", ID: "a\x00b", Value: "x"}, eventkit.ErrBadID)
		if _, err := l.Read(t.Context(), eventkit.ReadRequest{Stream: "s", From: "\x00"}); !errors.Is(err, eventkit.ErrBadCursor) {
			t.Fatalf("Read with a NUL cursor: %v", err)
		}
	})
}

// c encodes n as a cursor.
func c(n uint64) string { return eventkit.EncodeUint64(n) }

// appendN appends entries 1..n to stream with cursors c(i) and values "ei".
func appendN(t *testing.T, l eventkit.Log[string], stream string, n int) {
	t.Helper()
	for i := 1; i <= n; i++ {
		mustAppend(t, l, eventkit.AppendRequest[string]{Stream: stream, Cursor: c(uint64(i)), Value: "e" + strconv.Itoa(i)})
	}
}

func mustAppend(t *testing.T, l eventkit.Log[string], req eventkit.AppendRequest[string]) eventkit.AppendResponse {
	t.Helper()
	resp, err := l.Append(t.Context(), req)
	if err != nil {
		t.Fatalf("Append %+v: %v", req, err)
	}
	return resp
}

func mustFail(t *testing.T, l eventkit.Log[string], req eventkit.AppendRequest[string], want error) {
	t.Helper()
	if _, err := l.Append(t.Context(), req); !errors.Is(err, want) {
		t.Fatalf("Append %+v error = %v, want %v", req, err, want)
	}
}

func mustRead(t *testing.T, l eventkit.Log[string], stream, from string, limit int) eventkit.ReadResponse[string] {
	t.Helper()
	resp, err := l.Read(t.Context(), eventkit.ReadRequest{Stream: stream, From: from, Limit: limit})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	return resp
}

func mustLatest(t *testing.T, l eventkit.Log[string], stream string) string {
	t.Helper()
	resp, err := l.Latest(t.Context(), eventkit.LatestRequest{Stream: stream})
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	return resp.Cursor
}

func mustTail(t *testing.T, l eventkit.Log[string], stream string, n int) []eventkit.Entry[string] {
	t.Helper()
	resp, err := l.Tail(t.Context(), eventkit.TailRequest{Stream: stream, N: n})
	if err != nil {
		t.Fatalf("Tail: %v", err)
	}
	return resp.Entries
}

func values(es []eventkit.Entry[string]) string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.Value
	}
	return strings.Join(out, ",")
}

func ids(es []eventkit.Entry[string]) string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.ID
	}
	return strings.Join(out, ",")
}

func eq[V comparable](t *testing.T, got, want V, what string) {
	t.Helper()
	if got != want {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}
