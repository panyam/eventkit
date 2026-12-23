// Package conformance holds the test suites every Log and Bus backend
// runs. A backend's own _test.go calls RunLog or RunBus with a
// constructor, so memory, Redis and SQL backends agree on one contract.
package conformance

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/panyam/eventkit"
)

// LogOptions describes the backend under test.
type LogOptions struct {
	// MaxPerStream is the cap the Log was built with, or 0 when it
	// doesn't evict by count. The eviction subtest skips at 0.
	MaxPerStream int

	// AnyOrderCursors is set when the backend accepts caller cursors in
	// any order. Backends that need increasing caller cursors leave it
	// unset, and the concurrent subtest mints instead.
	AnyOrderCursors bool
}

// RunLog runs the Log suite. newLog returns an empty Log for each
// subtest.
func RunLog(t *testing.T, newLog func(t *testing.T) eventkit.Log[string], opts LogOptions) {
	t.Helper()

	appendN := func(t *testing.T, l eventkit.Log[string], stream string, n int) {
		t.Helper()
		for i := 1; i <= n; i++ {
			c := strconv.Itoa(i)
			if _, err := l.Append(t.Context(), eventkit.AppendRequest[string]{Stream: stream, Cursor: c, Value: "e" + c}); err != nil {
				t.Fatalf("Append %d: %v", i, err)
			}
		}
	}

	t.Run("ReadOnEmptyStreamReturnsNothing", func(t *testing.T) {
		l := newLog(t)
		resp := mustRead(t, l, "s", "", 10)
		eq(t, len(resp.Entries), 0, "entries")
		eq(t, resp.Next, "", "Next")
		eq(t, resp.Truncated, false, "Truncated")
	})

	t.Run("EmptyCursorReadsFromStart", func(t *testing.T) {
		l := newLog(t)
		appendN(t, l, "s", 1)
		resp := mustRead(t, l, "s", "", 10)
		eq(t, len(resp.Entries), 1, "entries")
		eq(t, resp.Entries[0].Value, "e1", "value")
		eq(t, resp.Entries[0].Cursor, "1", "cursor")
		eq(t, resp.Next, "1", "Next")
	})

	t.Run("ReadIsStrictlyAfterCursor", func(t *testing.T) {
		l := newLog(t)
		appendN(t, l, "s", 5)
		resp := mustRead(t, l, "s", "2", 10)
		eq(t, values(resp.Entries), "e3,e4,e5", "values")
		eq(t, resp.Next, "5", "Next")
		eq(t, resp.Truncated, false, "Truncated")
	})

	t.Run("ReadComparesCursorsNumerically", func(t *testing.T) {
		l := newLog(t)
		for _, c := range []string{"9", "10", "100"} {
			if _, err := l.Append(t.Context(), eventkit.AppendRequest[string]{Stream: "s", Cursor: c, Value: "e" + c}); err != nil {
				t.Fatal(err)
			}
		}
		eq(t, values(mustRead(t, l, "s", "9", 10).Entries), "e10,e100", "values after 9")
	})

	t.Run("ReadLimitClamps", func(t *testing.T) {
		l := newLog(t)
		appendN(t, l, "s", 5)
		resp := mustRead(t, l, "s", "0", 2)
		eq(t, values(resp.Entries), "e1,e2", "values")
		eq(t, resp.Next, "2", "Next")
		eq(t, len(mustRead(t, l, "s", "", 0).Entries), 1, "Limit 0 reads one")
	})

	t.Run("ReadPastLatestReturnsLatestAsNext", func(t *testing.T) {
		l := newLog(t)
		appendN(t, l, "s", 1)
		resp := mustRead(t, l, "s", "99", 10)
		eq(t, len(resp.Entries), 0, "entries")
		eq(t, resp.Next, "1", "Next")
	})

	t.Run("LatestReportsNewest", func(t *testing.T) {
		l := newLog(t)
		eq(t, mustLatest(t, l, "s"), "", "Latest on empty stream")
		appendN(t, l, "s", 3)
		eq(t, mustLatest(t, l, "s"), "3", "Latest")
	})

	t.Run("TailReturnsNewestOldestFirst", func(t *testing.T) {
		l := newLog(t)
		appendN(t, l, "s", 5)
		eq(t, values(mustTail(t, l, "s", 3)), "e3,e4,e5", "Tail 3")
		eq(t, values(mustTail(t, l, "s", 10)), "e1,e2,e3,e4,e5", "Tail past size")
		eq(t, len(mustTail(t, l, "s", 0)), 0, "Tail 0")
		eq(t, len(mustTail(t, l, "s", -1)), 0, "Tail -1")
		eq(t, len(mustTail(t, l, "none", 3)), 0, "Tail on empty stream")
	})

	t.Run("StreamsAreIsolated", func(t *testing.T) {
		l := newLog(t)
		appendN(t, l, "a", 1)
		if _, err := l.Append(t.Context(), eventkit.AppendRequest[string]{Stream: "b", Cursor: "1", Value: "b1"}); err != nil {
			t.Fatal(err)
		}
		eq(t, mustLatest(t, l, "a"), "1", "Latest a")
		eq(t, values(mustTail(t, l, "b", 10)), "b1", "Tail b")
		eq(t, values(mustRead(t, l, "a", "", 10).Entries), "e1", "Read a")
	})

	t.Run("TruncateThroughCursor", func(t *testing.T) {
		l := newLog(t)
		appendN(t, l, "s", 5)
		resp, err := l.Truncate(t.Context(), eventkit.TruncateRequest{Stream: "s", Through: "3"})
		if err != nil {
			t.Fatal(err)
		}
		eq(t, resp.Removed, 3, "Removed")
		eq(t, values(mustTail(t, l, "s", 10)), "e4,e5", "left")
		eq(t, mustRead(t, l, "s", "1", 10).Truncated, true, "Read below the cut is Truncated")
		eq(t, mustRead(t, l, "s", "4", 10).Truncated, false, "Read above the cut isn't Truncated")
	})

	t.Run("TruncateEmptyRemovesStream", func(t *testing.T) {
		l := newLog(t)
		appendN(t, l, "s", 3)
		if _, err := l.Truncate(t.Context(), eventkit.TruncateRequest{Stream: "s"}); err != nil {
			t.Fatal(err)
		}
		eq(t, mustLatest(t, l, "s"), "", "Latest")
		eq(t, len(mustRead(t, l, "s", "", 10).Entries), 0, "entries")
	})

	t.Run("EvictionMarksTruncated", func(t *testing.T) {
		if opts.MaxPerStream <= 0 {
			t.Skip("backend doesn't evict by count")
		}
		l := newLog(t)
		appendN(t, l, "s", opts.MaxPerStream+5)
		eq(t, mustRead(t, l, "s", "1", 100).Truncated, true, "Read of an evicted cursor")
		eq(t, mustLatest(t, l, "s"), strconv.Itoa(opts.MaxPerStream+5), "Latest")
	})

	t.Run("MintedCursorsIncreaseAndStayUnique", func(t *testing.T) {
		l := newLog(t)
		prev := map[string]int64{}
		for i := range 5 {
			stream := "a"
			if i%2 == 1 {
				stream = "b"
			}
			resp, err := l.Append(t.Context(), eventkit.AppendRequest[string]{Stream: stream, Value: "v"})
			if err != nil {
				t.Fatal(err)
			}
			n, err := eventkit.ParseCursor(resp.Cursor)
			if err != nil || resp.Cursor == "" {
				t.Fatalf("minted cursor %q: %v", resp.Cursor, err)
			}
			if n <= prev[stream] {
				t.Fatalf("minted cursor %d in %s after %d", n, stream, prev[stream])
			}
			prev[stream] = n
		}
		got := mustRead(t, l, "a", "", 10).Entries
		eq(t, len(got), 3, "entries in a")
	})

	t.Run("ConcurrentAppendsAllLand", func(t *testing.T) {
		l := newLog(t)
		const n = 100
		var wg sync.WaitGroup
		errs := make(chan error, n)
		for i := 1; i <= n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				req := eventkit.AppendRequest[string]{Stream: "s", Value: "e" + strconv.Itoa(i)}
				if opts.AnyOrderCursors {
					req.Cursor = strconv.Itoa(i)
				}
				if _, err := l.Append(context.Background(), req); err != nil {
					errs <- err
				}
			}(i)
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

	t.Run("WaitReturnsAtOnceWhenBehind", func(t *testing.T) {
		l := newLog(t)
		appendN(t, l, "s", 2)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		resp, err := l.Wait(ctx, eventkit.WaitRequest{Stream: "s", After: "1"})
		if err != nil {
			t.Fatal(err)
		}
		eq(t, resp.Latest, "2", "Latest")
	})

	t.Run("WaitWakesOnAppend", func(t *testing.T) {
		l := newLog(t)
		appendN(t, l, "s", 1)
		got := make(chan string, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		go func() {
			resp, err := l.Wait(ctx, eventkit.WaitRequest{Stream: "s", After: "1"})
			if err != nil {
				got <- "error: " + err.Error()
				return
			}
			got <- resp.Latest
		}()
		time.Sleep(50 * time.Millisecond)
		if _, err := l.Append(t.Context(), eventkit.AppendRequest[string]{Stream: "s", Cursor: "2", Value: "e2"}); err != nil {
			t.Fatal(err)
		}
		eq(t, <-got, "2", "Wait result")
	})

	t.Run("WaitEndsWithContext", func(t *testing.T) {
		l := newLog(t)
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		_, err := l.Wait(ctx, eventkit.WaitRequest{Stream: "s"})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Wait error = %v, want DeadlineExceeded", err)
		}
	})

	t.Run("BadCursorIsRejected", func(t *testing.T) {
		l := newLog(t)
		if _, err := l.Read(t.Context(), eventkit.ReadRequest{Stream: "s", After: "x"}); err == nil {
			t.Fatal("Read with cursor x succeeded")
		}
	})
}

func mustRead(t *testing.T, l eventkit.Log[string], stream, after string, limit int) eventkit.ReadResponse[string] {
	t.Helper()
	resp, err := l.Read(t.Context(), eventkit.ReadRequest{Stream: stream, After: after, Limit: limit})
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
	out := ""
	for i, e := range es {
		if i > 0 {
			out += ","
		}
		out += e.Value
	}
	return out
}

func eq[V comparable](t *testing.T, got, want V, what string) {
	t.Helper()
	if got != want {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}
