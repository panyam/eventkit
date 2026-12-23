package eventkit_test

import (
	"testing"
	"time"

	"github.com/panyam/eventkit"
	"github.com/panyam/eventkit/conformance"
)

func TestMemoryLog(t *testing.T) {
	newLog := func(max int) conformance.NewLogFunc {
		return func(_ *testing.T, rules eventkit.Rules) eventkit.Log[string] {
			return eventkit.NewMemoryLog[string](eventkit.MemoryOptions{MaxPerStream: max, Rules: rules})
		}
	}
	t.Run("Bounded", func(t *testing.T) {
		conformance.RunLog(t, newLog(50), conformance.LogOptions{MaxPerStream: 50})
	})
	t.Run("Unbounded", func(t *testing.T) {
		conformance.RunLog(t, newLog(0), conformance.LogOptions{})
	})
}

func TestMemoryBus(t *testing.T) {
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

func TestEncodeUint64SortsAsBytes(t *testing.T) {
	prev := ""
	for _, n := range []uint64{0, 1, 9, 10, 100, 1 << 40, ^uint64(0)} {
		c := eventkit.EncodeUint64(n)
		if c <= prev {
			t.Fatalf("EncodeUint64(%d) = %q sorts at or before %q", n, c, prev)
		}
		if got, err := eventkit.DecodeUint64(c); err != nil || got != n {
			t.Fatalf("DecodeUint64(%q) = %d, %v", c, got, err)
		}
		prev = c
	}
	for _, bad := range []string{"", "1", "x0000000000000000000", "-0000000000000000001"} {
		if _, err := eventkit.DecodeUint64(bad); err == nil {
			t.Fatalf("DecodeUint64(%q) succeeded", bad)
		}
	}
}

func TestEncodeTimeRoundTrips(t *testing.T) {
	at := time.Date(2026, 12, 23, 10, 0, 0, 123, time.UTC)
	got, err := eventkit.DecodeTime(eventkit.EncodeTime(at))
	if err != nil || !got.Equal(at) {
		t.Fatalf("DecodeTime(EncodeTime(%v)) = %v, %v", at, got, err)
	}
	if eventkit.EncodeTime(at) >= eventkit.EncodeTime(at.Add(time.Nanosecond)) {
		t.Fatal("a later time doesn't sort after an earlier one")
	}
	if eventkit.EncodeTime(time.Unix(-1, 0)) != eventkit.EncodeUint64(0) {
		t.Fatal("a time before 1970 doesn't encode as 0")
	}
}

func TestAdvanceDropsSeenEntriesAtTheCursor(t *testing.T) {
	e := func(id, cursor string) eventkit.Entry[string] { return eventkit.Entry[string]{ID: id, Cursor: cursor} }
	p := eventkit.Position{}

	p, got := eventkit.Advance(p, []eventkit.Entry[string]{e("a", "1"), e("b", "1")})
	if len(got) != 2 || p.Cursor != "1" || len(p.Seen) != 2 {
		t.Fatalf("first page: %v, %+v", got, p)
	}

	// The next Read from "1" returns a and b again, a late tie c, and d.
	p, got = eventkit.Advance(p, []eventkit.Entry[string]{e("a", "1"), e("b", "1"), e("c", "1"), e("d", "2")})
	if len(got) != 2 || got[0].ID != "c" || got[1].ID != "d" {
		t.Fatalf("second page kept %v", got)
	}
	if p.Cursor != "2" || len(p.Seen) != 1 || p.Seen[0] != "d" {
		t.Fatalf("Position after the second page = %+v", p)
	}

	// A reader resuming from further back gets older entries through, and
	// its Position stays put.
	p, got = eventkit.Advance(p, []eventkit.Entry[string]{e("z", "0"), e("d", "2")})
	if len(got) != 1 || got[0].ID != "z" || p.Cursor != "2" {
		t.Fatalf("window read: %v, %+v", got, p)
	}
}
