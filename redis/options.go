// Package ekredis puts eventkit's Log on Redis Streams and its Bus on
// Redis pubsub. Every process pointed at the same Redis shares the
// streams and the channels.
package ekredis

import (
	"encoding/json"

	"github.com/redis/go-redis/v9"
)

// DefaultPrefix namespaces keys and channels when Options.Prefix is empty.
const DefaultPrefix = "eventkit"

// Options configures a Redis-backed Log or Bus.
type Options struct {
	// Client is required. The caller owns it, and Close here never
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

// Codec turns a value into bytes and back. Decode(Encode(v)) must give
// back a value equal to v.
type Codec[T any] interface {
	Encode(T) ([]byte, error)
	Decode([]byte) (T, error)
}

// JSONCodec is the default Codec, using encoding/json.
type JSONCodec[T any] struct{}

// Encode marshals v to JSON.
func (JSONCodec[T]) Encode(v T) ([]byte, error) { return json.Marshal(v) }

// Decode unmarshals JSON into a T. It returns T's zero value on error.
func (JSONCodec[T]) Decode(b []byte) (T, error) {
	var v T
	err := json.Unmarshal(b, &v)
	return v, err
}
