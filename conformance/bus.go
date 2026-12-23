package conformance

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/panyam/eventkit"
)

// NewBusPair builds two Buses on one shared backend, each with its own
// Handler. They stand in for two replicas.
type NewBusPair func(t *testing.T, a, b eventkit.Handler[string]) (eventkit.Bus[string], eventkit.Bus[string])

// RunBus runs the Bus suite. Subscriptions on some brokers take effect a
// moment after Subscribe returns, so the suite publishes until the first
// message arrives, then checks the rest in order behind it.
func RunBus(t *testing.T, newPair NewBusPair) {
	t.Helper()

	t.Run("PeerGetsPublishAndPublisherDoesNot", func(t *testing.T) {
		ra, rb := &recorder{}, &recorder{}
		a, b := start(t, newPair, ra, rb, "chat")
		awaitDelivery(t, a, rb, "chat", "warmup")
		if err := a.Publish(t.Context(), "chat", "hello"); err != nil {
			t.Fatal(err)
		}
		rb.waitFor(t, "chat:hello")
		// a publishes nothing more, and b publishes once. a's own
		// publishes must not have reached a.
		awaitDelivery(t, b, ra, "chat", "from-b")
		for _, m := range ra.all() {
			if m != "chat:from-b" {
				t.Fatalf("a got %q, its own publish", m)
			}
		}
	})

	t.Run("UnsubscribedTopicIsDropped", func(t *testing.T) {
		ra, rb := &recorder{}, &recorder{}
		a, _ := start(t, newPair, ra, rb, "chat")
		awaitDelivery(t, a, rb, "chat", "warmup")
		if err := a.Publish(t.Context(), "other", "x"); err != nil {
			t.Fatal(err)
		}
		if err := a.Publish(t.Context(), "chat", "marker"); err != nil {
			t.Fatal(err)
		}
		rb.waitFor(t, "chat:marker")
		for _, m := range rb.all() {
			if m == "other:x" {
				t.Fatal("b got a message on a topic it never subscribed to")
			}
		}
	})

	t.Run("SubscribeAfterRun", func(t *testing.T) {
		ra, rb := &recorder{}, &recorder{}
		a, b := start(t, newPair, ra, rb, "chat")
		if err := b.Subscribe(t.Context(), "late"); err != nil {
			t.Fatal(err)
		}
		awaitDelivery(t, a, rb, "late", "x")
	})

	t.Run("CloseStopsRunAndIsIdempotent", func(t *testing.T) {
		ra, rb := &recorder{}, &recorder{}
		a, b := newPair(t, ra.handle, rb.handle)
		done := make(chan error, 1)
		go func() { done <- b.Run(context.Background()) }()
		time.Sleep(50 * time.Millisecond)
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Run after Close returned %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Run didn't return after Close")
		}
		_ = a.Close()
	})
}

// start builds a pair, subscribes both to topic, and runs them until the
// test ends.
func start(t *testing.T, newPair NewBusPair, ra, rb *recorder, topic string) (eventkit.Bus[string], eventkit.Bus[string]) {
	t.Helper()
	a, b := newPair(t, ra.handle, rb.handle)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, bus := range []eventkit.Bus[string]{a, b} {
		if err := bus.Subscribe(t.Context(), topic); err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() { defer wg.Done(); _ = bus.Run(ctx) }()
	}
	t.Cleanup(func() {
		cancel()
		_ = a.Close()
		_ = b.Close()
		wg.Wait()
	})
	return a, b
}

// awaitDelivery publishes v on topic from pub until r has it.
func awaitDelivery(t *testing.T, pub eventkit.Bus[string], r *recorder, topic, v string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := pub.Publish(t.Context(), topic, v); err != nil {
			t.Fatal(err)
		}
		if r.has(topic + ":" + v) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s:%s never arrived", topic, v)
}

type recorder struct {
	mu   sync.Mutex
	msgs []string
}

func (r *recorder) handle(_ context.Context, topic, v string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, topic+":"+v)
	return nil
}

func (r *recorder) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.msgs...)
}

func (r *recorder) has(m string) bool {
	for _, x := range r.all() {
		if x == m {
			return true
		}
	}
	return false
}

func (r *recorder) waitFor(t *testing.T, m string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if r.has(m) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s never arrived", m)
}
