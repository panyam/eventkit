// Package redistest gives tests a Redis client. Import it from _test.go
// files only.
package redistest

import (
	"os"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// AddrEnv names the variable that points tests at a real Redis.
const AddrEnv = "EVENTKIT_TEST_REDIS_ADDR"

// NewClient returns a client on an empty Redis, closed when the test
// ends. It starts an in-process miniredis, or connects to the address in
// EVENTKIT_TEST_REDIS_ADDR and flushes it first.
func NewClient(t testing.TB) *redis.Client {
	t.Helper()
	addr := os.Getenv(AddrEnv)
	if addr == "" {
		mr, err := miniredis.Run()
		if err != nil {
			t.Fatalf("miniredis: %v", err)
		}
		t.Cleanup(mr.Close)
		addr = mr.Addr()
	}
	cli := redis.NewClient(&redis.Options{Addr: addr})
	if err := cli.FlushDB(t.Context()).Err(); err != nil {
		t.Fatalf("FLUSHDB: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}
