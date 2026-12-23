package ekredis_test

import (
	"strings"
	"testing"

	"github.com/panyam/eventkit"
	"github.com/panyam/eventkit/conformance"
	ekredis "github.com/panyam/eventkit/redis"
	"github.com/panyam/eventkit/redis/redistest"
)

func newLog(max int64) conformance.NewLogFunc {
	return func(t *testing.T, rules eventkit.Rules) eventkit.Log[string] {
		l, err := ekredis.NewLog(ekredis.Options{Client: redistest.NewClient(t)}, ekredis.LogOptions[string]{MaxPerStream: max, Rules: rules})
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
}

func TestLog(t *testing.T) {
	t.Run("Bounded", func(t *testing.T) {
		conformance.RunLog(t, newLog(50), conformance.LogOptions{MaxPerStream: 50})
	})
	t.Run("Unbounded", func(t *testing.T) {
		conformance.RunLog(t, newLog(0), conformance.LogOptions{})
	})
}

func TestBus(t *testing.T) {
	conformance.RunBus(t, func(t *testing.T, a, b eventkit.Handler[string]) (eventkit.Bus[string], eventkit.Bus[string]) {
		cli := redistest.NewClient(t)
		ba, err := ekredis.NewBus(ekredis.Options{Client: cli}, ekredis.BusOptions[string]{}, a)
		if err != nil {
			t.Fatal(err)
		}
		bb, err := ekredis.NewBus(ekredis.Options{Client: cli}, ekredis.BusOptions[string]{}, b)
		if err != nil {
			t.Fatal(err)
		}
		return ba, bb
	})
}

// prefixMarker keeps the origin inside the value as "origin/value".
type prefixMarker struct{}

func (prefixMarker) Stamp(v, origin string) string { return origin + "/" + v }
func (prefixMarker) Origin(v string) string {
	o, _, _ := strings.Cut(v, "/")
	return o
}
func (prefixMarker) Strip(v string) string {
	_, rest, _ := strings.Cut(v, "/")
	return rest
}

func TestBusWithMarker(t *testing.T) {
	conformance.RunBus(t, func(t *testing.T, a, b eventkit.Handler[string]) (eventkit.Bus[string], eventkit.Bus[string]) {
		cli := redistest.NewClient(t)
		bo := ekredis.BusOptions[string]{Marker: prefixMarker{}}
		ba, err := ekredis.NewBus(ekredis.Options{Client: cli}, bo, a)
		if err != nil {
			t.Fatal(err)
		}
		bb, err := ekredis.NewBus(ekredis.Options{Client: cli}, bo, b)
		if err != nil {
			t.Fatal(err)
		}
		return ba, bb
	})
}
