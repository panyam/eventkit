package ekredis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/panyam/eventkit"
)

// Bus is an eventkit.Bus on Redis pubsub. Topic T goes out on channel
// "<Prefix>.<T>". Redis pubsub drops messages for a subscriber that
// isn't connected, so delivery is at most once.
//
// By default a message on the wire is the publisher's 32-character
// origin marker, a "|", then the encoded value. A BusOptions.Marker
// changes that: the marker rides inside the value, and the wire carries
// the encoded value alone. mcpkit uses a Marker so its events keep their
// existing wire shape.
type Bus[T any] struct {
	opts    Options
	codec   Codec[T]
	marker  OriginMarker[T]
	origin  string
	handler eventkit.Handler[T]

	mu       sync.Mutex
	pubsub   *redis.PubSub
	channels map[string]struct{}
	closed   bool
	done     chan struct{}
}

// OriginMarker stores a Bus's origin marker inside a value, for payloads
// that have room for one, such as a metadata map.
type OriginMarker[T any] interface {
	// Stamp returns v carrying origin. It must not change the caller's
	// copy of v through shared maps or slices.
	Stamp(v T, origin string) T
	// Origin returns the marker v carries, or "".
	Origin(v T) string
	// Strip returns v without a marker. The Bus calls it on every
	// received value before the Handler runs.
	Strip(v T) T
}

// BusOptions configures a Bus.
type BusOptions[T any] struct {
	// Codec encodes values. The default is JSONCodec.
	Codec Codec[T]
	// Marker puts the origin marker inside the value. The default frames
	// the encoded value with the marker instead.
	Marker OriginMarker[T]
	// Origin sets the marker, for tests. The default is random.
	Origin string
}

// NewBus returns a Bus that hands each message from another process to
// handler.
func NewBus[T any](opts Options, bopts BusOptions[T], handler eventkit.Handler[T]) (*Bus[T], error) {
	if opts.Client == nil {
		return nil, errors.New("ekredis.NewBus: Options.Client is required")
	}
	if handler == nil {
		return nil, errors.New("ekredis.NewBus: handler is required")
	}
	if bopts.Codec == nil {
		bopts.Codec = JSONCodec[T]{}
	}
	if bopts.Origin == "" {
		o, err := eventkit.NewOriginID()
		if err != nil {
			return nil, fmt.Errorf("ekredis.NewBus: origin: %w", err)
		}
		bopts.Origin = o
	}
	return &Bus[T]{
		opts:     opts.withDefaults(),
		codec:    bopts.Codec,
		marker:   bopts.Marker,
		origin:   bopts.Origin,
		handler:  handler,
		channels: map[string]struct{}{},
		done:     make(chan struct{}),
	}, nil
}

// Origin returns this Bus's marker.
func (b *Bus[T]) Origin() string { return b.origin }

func (b *Bus[T]) channel(topic string) string { return b.opts.Prefix + "." + topic }

// Publish implements eventkit.Bus. A PUBLISH that reaches no subscriber
// isn't an error.
func (b *Bus[T]) Publish(ctx context.Context, topic string, v T) error {
	var body []byte
	var err error
	if b.marker != nil {
		body, err = b.codec.Encode(b.marker.Stamp(v, b.origin))
	} else {
		var enc []byte
		enc, err = b.codec.Encode(v)
		body = append([]byte(b.origin+"|"), enc...)
	}
	if err != nil {
		return fmt.Errorf("ekredis: encode: %w", err)
	}
	ch := b.channel(topic)
	if err := b.opts.Client.Publish(ctx, ch, body).Err(); err != nil {
		return fmt.Errorf("ekredis: PUBLISH %s: %w", ch, err)
	}
	return nil
}

// Subscribe implements eventkit.Bus.
func (b *Bus[T]) Subscribe(ctx context.Context, topics ...string) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return eventkit.ErrBusClosed
	}
	var fresh []string
	for _, t := range topics {
		ch := b.channel(t)
		if _, ok := b.channels[ch]; !ok {
			b.channels[ch] = struct{}{}
			fresh = append(fresh, ch)
		}
	}
	ps := b.pubsub
	b.mu.Unlock()
	if ps != nil && len(fresh) > 0 {
		if err := ps.Subscribe(ctx, fresh...); err != nil {
			return fmt.Errorf("ekredis: SUBSCRIBE: %w", err)
		}
	}
	return nil
}

// Run implements eventkit.Bus. A message that fails to decode is logged
// and dropped, so one bad body can't stop the loop. go-redis reconnects
// on its own after a Redis restart.
func (b *Bus[T]) Run(ctx context.Context) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return eventkit.ErrBusClosed
	}
	if b.pubsub != nil {
		b.mu.Unlock()
		return errors.New("ekredis: Run called twice")
	}
	initial := make([]string, 0, len(b.channels))
	for ch := range b.channels {
		initial = append(initial, ch)
	}
	ps := b.opts.Client.Subscribe(ctx, initial...)
	b.pubsub = ps
	b.mu.Unlock()

	msgs := ps.Channel()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-b.done:
			return nil
		case m, ok := <-msgs:
			if !ok {
				return nil
			}
			topic := strings.TrimPrefix(m.Channel, b.opts.Prefix+".")
			v, origin, err := b.unwrap([]byte(m.Payload))
			if err != nil {
				b.opts.Logger("ekredis: decode on %q: %v", m.Channel, err)
				continue
			}
			if origin == b.origin {
				continue
			}
			if err := b.handler(ctx, topic, v); err != nil {
				b.opts.Logger("ekredis: handler on %q: %v", m.Channel, err)
			}
		}
	}
}

func (b *Bus[T]) unwrap(body []byte) (v T, origin string, err error) {
	if b.marker != nil {
		if v, err = b.codec.Decode(body); err != nil {
			return v, "", err
		}
		origin = b.marker.Origin(v)
		return b.marker.Strip(v), origin, nil
	}
	o, rest, ok := strings.Cut(string(body), "|")
	if !ok {
		return v, "", errors.New("missing origin frame")
	}
	v, err = b.codec.Decode([]byte(rest))
	return v, o, err
}

// Close implements eventkit.Bus. It closes the pubsub connection and
// leaves the client open.
func (b *Bus[T]) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	ps := b.pubsub
	b.pubsub = nil
	b.mu.Unlock()
	close(b.done)
	if ps != nil {
		return ps.Close()
	}
	return nil
}

var _ eventkit.Bus[int] = (*Bus[int])(nil)
