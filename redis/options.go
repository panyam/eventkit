// Package ekredis puts eventkit's Log in Redis sorted sets and its Bus on
// Redis pubsub. Every process pointed at the same Redis shares the
// streams and the channels.
package ekredis

import (
	"github.com/redis/go-redis/v9"

	"github.com/panyam/eventkit"
)

// DefaultPrefix namespaces keys and channels when Options.Prefix is empty.
const DefaultPrefix = "eventkit"

// Options configures a Redis-backed Log or Bus.
type Options struct {
	// Client is required. The caller closes it. Close here never
	// closes it. A *redis.Client and a *redis.ClusterClient both fit.
	Client redis.UniversalClient

	// Prefix namespaces keys and channels. A Log's stream S lives at
	// "<Prefix>:log:{S}", and a Bus topic T on channel "<Prefix>.<T>".
	Prefix string

	// Logger reports decode and handler failures. The default drops them.
	Logger func(format string, args ...any)
}

func (o Options) withDefaults() Options {
	if o.Prefix == "" {
		o.Prefix = DefaultPrefix
	}
	if o.Logger == nil {
		o.Logger = func(string, ...any) {}
	}
	return o
}

// Codec is eventkit.Codec, kept here so callers of this package need one
// import.
type Codec[T any] = eventkit.Codec[T]

// JSONCodec is eventkit.JSONCodec.
type JSONCodec[T any] = eventkit.JSONCodec[T]
