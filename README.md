# cachex

`cachex` is a lightweight, zero-dependency, generic in-memory TTL cache and keyed delayed-task wheel for Go 1.27+.

## Design

- **Sharded `sync.RWMutex` + Cache-Line Padding**: Keys are partitioned across power-of-two shards using `hash/maphash.Comparable` (supporting any `K comparable` with hardware-accelerated hashing and zero third-party dependencies). Reads acquire only `RLock`—even single hot keys scale across all CPU cores without write-lock upgrades.
- **Single Background Expiration Driver**: Only one lightweight background goroutine and one `time.Ticker` advance all shards' expiration wheels, avoiding per-shard goroutine overhead.
- **Single-Layer Time Wheel + Overflow Lazily-Sorted Slice**:
  - Near-term TTLs (default: within 1 hour across 3600 x 1s slots) are placed directly into O(1) wheel slots. High-frequency overwrites within the same tick reuse the slot entry with zero zombie buildup.
  - Long TTLs beyond one wheel revolution are appended to an overflow slice in O(1) and lazily sorted in **descending** `expireAt` order on wheel revolution, popping promotable/expired items from the tail with `clear(s[cut:])` and `s = s[:cut]`.
  - Versioned entries (`version uint64`) eliminate O(N) removal scans on overwrite/delete, with automatic zombie compaction and lazy expiration on `Get`.
- **Monotonic Clock**: Expiration timestamps are stored as `int64` nanosecond offsets from an epoch (`time.Since(epoch)`), avoiding `time.Time` pointer/GC overhead and NTP clock jumps.
- **Optional Bounded Capacity**: `WithMaxEntries(n)` uses Redis-style 5-key random sampling eviction (expired first, then earliest-expiring, then oldest) with zero extra memory overhead.
- **Resource Cleanup (`Evictable` / `EvictFunc`) & `Take`**: If `V` implements `OnEvict(reason EvictReason)`, it is invoked outside shard locks (exactly once per entry) on expiration, capacity eviction, deletion, replacement, or `Close()`. Use `Take(key)` to atomically remove and reclaim ownership without triggering `OnEvict`. Plain value types incur zero overhead.

## Install

Requires Go 1.27.0 or later:

```sh
go get -u github.com/lee-ext/cachex
```

## Quick Start

```go
package main

import (
	"fmt"
	"time"

	"github.com/lee-ext/cachex"
)

func main() {
	c := cachex.New[string, string](
		cachex.WithShards(32),
		cachex.WithDefaultTTL(5*time.Minute),
		cachex.WithTickInterval(time.Second),
		cachex.WithWheelSize(3600),
		cachex.WithMaxEntries(100_000),
	)
	defer c.Close()

	c.Set("user:42", "alice")                              // uses default TTL (5m)
	c.SetWithTTL("user:43", "bob", 30*time.Second)         // explicit TTL
	c.SetWithTTL("config:v1", "prod", cachex.NoTTL)        // never expires (-1)
	c.SetNX("msg:1001", "dedup")                           // set if absent/expired
	c.Touch("user:42")                                     // renew with default TTL

	if name, ok := c.Get("user:42"); ok {
		fmt.Println("hit:", name)
	}

	for k, v := range c.All() {
		fmt.Println(k, "=", v)
	}
}
```

> **TTL semantics**:
> - `cachex.NoTTL` (`-1`) marks an entry as never expiring.
> - Passing `0` or any other non-positive duration to `*WithTTL` treats the entry as immediately expired (not stored / deletes any existing entry).
> - Calling `Set`, `SetNX`, or `Touch` without configuring `WithDefaultTTL` panics (fail-fast).

## Keyed Delayed Tasks (`EvictFunc` + `Take`)

Because `cachex` shares a single `time.Ticker` across a sharded time wheel, `Cache[K, EvictFunc]` doubles as a lightweight keyed delayed-task scheduler—with O(1) schedule, reschedule/debounce (`TouchWithTTL`), silent cancel (`Take`), and graceful shutdown (`Close`):

```go
tasks := cachex.New[string, cachex.EvictFunc](
	cachex.WithTickInterval(100 * time.Millisecond),
	cachex.WithWheelSize(600), // 1m near-term window; longer delays use overflow
)
defer tasks.Close()

// Schedule a delayed task (e.g., message ACK timeout).
tasks.SetWithTTL("ack:msg-1001", func(reason cachex.EvictReason) {
	if reason == cachex.EvictExpired {
		fmt.Println("ACK timeout for msg-1001")
	}
}, 5*time.Second)

// Reschedule / debounce without allocating a new timer.
tasks.TouchWithTTL("ack:msg-1001", 10*time.Second)

// ACK arrived: cancel silently without invoking OnEvict.
tasks.Take("ack:msg-1001")
```

> Keep `OnEvict` callbacks lightweight and non-blocking; offload slow I/O to a worker goroutine/pool.

## Benchmarks

Apple M6 (12 cores), Go 1.27, `go test -bench . -benchmem`:

```text
BenchmarkCacheSet-12                  25.30 ns/op    0 B/op    0 allocs/op
BenchmarkCacheGet-12                  17.12 ns/op    0 B/op    0 allocs/op
BenchmarkCacheParallelGet-12          11.47 ns/op    0 B/op    0 allocs/op
BenchmarkCacheParallelHotKeyGet-12    51.62 ns/op    0 B/op    0 allocs/op
```

## License

MIT — see [LICENSE](LICENSE).
