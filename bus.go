package eventkit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
)

// Bus is a fire-and-forget pub/sub link between processes. Say three
// replicas each serve some clients, and one replica produces an event.
// It publishes the event on the Bus, and each other replica subscribed
// to the topic gets it once and delivers it to its own clients.
//
// Delivery is at most once. A Bus that isn't running, or not yet
// subscribed, misses messages. Use a Log when a reader must catch up.
//
// A Bus never hands a process its own publish. Each Bus has an origin
// marker, stamps it on what it publishes, and drops messages that carry
// its own marker. The publisher has already handled its event locally.
//
// The Handler given at construction runs once per message, on Run's
// goroutine, one message at a time.
type Bus[T any] interface {
	// Publish sends v to every other Bus subscribed to topic.
	Publish(ctx context.Context, topic string, v T) error

	// Subscribe adds topics. Repeating a topic does nothing. It works
	// before or after Run.
	Subscribe(ctx context.Context, topics ...string) error

	// Run receives until ctx ends or Close is called, and returns nil
	// then. Call it once.
	Run(ctx context.Context) error

	// Close stops Run and releases the Bus. It's idempotent.
	Close() error
}

// Handler receives one message from a Bus. An error is logged by the Bus
// or dropped. It doesn't stop delivery.
type Handler[T any] func(ctx context.Context, topic string, v T) error

// ErrBusClosed is returned by Subscribe and Run on a closed Bus.
var ErrBusClosed = errors.New("eventkit: bus closed")

// NewOriginID returns a random 16-byte hex marker for a Bus.
func NewOriginID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// Hub connects MemoryBuses in one process, standing in for a broker.
// Tests use one Hub per simulated cluster.
type Hub[T any] struct {
	mu    sync.RWMutex
	buses map[string]*MemoryBus[T]
}

// NewHub returns an empty Hub.
func NewHub[T any]() *Hub[T] {
	return &Hub[T]{buses: map[string]*MemoryBus[T]{}}
}

func (h *Hub[T]) publish(topic string, v T, origin string) {
	h.mu.RLock()
	targets := make([]*MemoryBus[T], 0, len(h.buses))
	for _, b := range h.buses {
		targets = append(targets, b)
	}
	h.mu.RUnlock()
	for _, b := range targets {
		select {
		case b.incoming <- memFrame[T]{topic: topic, value: v, origin: origin}:
		default:
			// A full queue means a stuck handler. Dropping keeps the
			// publisher from blocking, as a broker would.
		}
	}
}

// MemoryBus is the in-process Bus, attached to a Hub. Each Bus queues up
// to 1024 messages; past that, messages to it are dropped.
type MemoryBus[T any] struct {
	hub     *Hub[T]
	origin  string
	handler Handler[T]

	mu       sync.Mutex
	topics   map[string]struct{}
	incoming chan memFrame[T]
	closed   bool
	done     chan struct{}
}

type memFrame[T any] struct {
	topic  string
	value  T
	origin string
}

// NewMemoryBus attaches a Bus to hub. handler must be non-nil.
func NewMemoryBus[T any](hub *Hub[T], handler Handler[T]) (*MemoryBus[T], error) {
	if hub == nil || handler == nil {
		return nil, errors.New("eventkit.NewMemoryBus: hub and handler are required")
	}
	origin, err := NewOriginID()
	if err != nil {
		return nil, err
	}
	b := &MemoryBus[T]{
		hub:      hub,
		origin:   origin,
		handler:  handler,
		topics:   map[string]struct{}{},
		incoming: make(chan memFrame[T], 1024),
		done:     make(chan struct{}),
	}
	hub.mu.Lock()
	hub.buses[origin] = b
	hub.mu.Unlock()
	return b, nil
}

// Publish implements Bus.
func (b *MemoryBus[T]) Publish(_ context.Context, topic string, v T) error {
	b.hub.publish(topic, v, b.origin)
	return nil
}

// Subscribe implements Bus.
func (b *MemoryBus[T]) Subscribe(_ context.Context, topics ...string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrBusClosed
	}
	for _, t := range topics {
		b.topics[t] = struct{}{}
	}
	return nil
}

// Run implements Bus.
func (b *MemoryBus[T]) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-b.done:
			return nil
		case f := <-b.incoming:
			if f.origin == b.origin {
				continue
			}
			b.mu.Lock()
			_, ok := b.topics[f.topic]
			b.mu.Unlock()
			if ok {
				_ = b.handler(ctx, f.topic, f.value)
			}
		}
	}
}

// Close implements Bus. It detaches the Bus from its Hub.
func (b *MemoryBus[T]) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.mu.Unlock()
	b.hub.mu.Lock()
	delete(b.hub.buses, b.origin)
	b.hub.mu.Unlock()
	close(b.done)
	return nil
}

var _ Bus[int] = (*MemoryBus[int])(nil)
