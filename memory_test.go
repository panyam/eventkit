package eventkit_test

import (
	"context"
	"testing"

	"github.com/panyam/eventkit"
	"github.com/panyam/eventkit/conformance"
)

func TestMemoryLog(t *testing.T) {
	newLog := func(max int) func(*testing.T) eventkit.Log[string] {
		return func(*testing.T) eventkit.Log[string] {
			return eventkit.NewMemoryLog[string](eventkit.MemoryOptions{MaxPerStream: max})
		}
	}
	t.Run("Bounded", func(t *testing.T) {
		conformance.RunLog(t, newLog(50), conformance.LogOptions{MaxPerStream: 50, AnyOrderCursors: true})
	})
	t.Run("Unbounded", func(t *testing.T) {
		conformance.RunLog(t, newLog(0), conformance.LogOptions{AnyOrderCursors: true})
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

type counter map[string]int64

func (c counter) Incr(_ context.Context, key string) (int64, error) {
	c[key]++
	return c[key], nil
}

func TestCursorProviders(t *testing.T) {
	ctx := t.Context()
	p := eventkit.NewInProcessCursors()
	for _, want := range []string{"1", "2"} {
		if got, _ := p.Next(ctx, "a"); got != want {
			t.Fatalf("InProcessCursors a = %s, want %s", got, want)
		}
	}
	if got, _ := p.Next(ctx, "b"); got != "1" {
		t.Fatalf("InProcessCursors b = %s, want 1", got)
	}

	c := counter{}
	q := eventkit.NewInt64IncrCursors(c, "")
	if got, _ := q.Next(ctx, "a"); got != "1" {
		t.Fatalf("Int64IncrCursors = %s, want 1", got)
	}
	if c[eventkit.DefaultCursorKeyPrefix+"a"] != 1 {
		t.Fatalf("counter keys = %v", c)
	}
}

func TestParseCursor(t *testing.T) {
	for in, want := range map[string]int64{"": 0, "0": 0, "42": 42} {
		if got, err := eventkit.ParseCursor(in); err != nil || got != want {
			t.Fatalf("ParseCursor(%q) = %d, %v", in, got, err)
		}
	}
	for _, bad := range []string{"x", "-1", "1.5"} {
		if _, err := eventkit.ParseCursor(bad); err == nil {
			t.Fatalf("ParseCursor(%q) succeeded", bad)
		}
	}
}
