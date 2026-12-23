# cachex

`cachex` is a lightweight, zero-dependency, generic in-memory TTL cache and keyed delayed-task wheel for Go 1.27+.

## Design

- **Sharded `sync.RWMutex` + Cache-Line Padding**: Keys are partitioned across power-of-two shards using `hash/maphash.Comparable` (supporting any `K comparable` with hardware-accelerated hashing and zero third-party dependencies). Reads acquire only `RLock`—even single hot keys scale across all CPU cores without write-lock upgrades.
- **Single Adaptive Expiration Driver (Zero Tick Configuration, <= 5ms Precision)**: Only one lightweight background goroutine drives all shards on a fixed 1-second wheel tick (`m = 1000ms`). Entries expiring before the next wheel tick automatically schedule an early wakeup (`<= 5ms` coalescing window), so callers never need to tune a scan interval while sub-second and fractional-second expirations still fire within 5ms.
- **3-Tier Time Wheel + Idle-Pre-Sorted Overflow Slice**:
  - **Sub-second `near` slice**: Entries expiring before the next 1s tick live in a descending lazily-sorted slice popped from the tail in O(1) for `<= 5ms` accuracy.
  - **Fixed 1s `slots`**: Medium-term TTLs (default: up to 1 hour across 3600 x 1s floor-indexed slots) land directly in O(1) wheel slots. High-frequency overwrites within the same 1s bucket reuse the slot entry with zero zombie buildup; fractional-second remainders promote seamlessly into `near` when their 1s slot arrives.
  - **Long-term `overflow` slice**: TTLs beyond one wheel revolution append in O(1) and are **pre-sorted during idle ticks** (when no expiration occurred) in descending `expireAt` order, avoiding sort spikes during expiration bursts.
  - Versioned entries (`version uint64`) eliminate O(N) removal scans on overwrite/delete, with automatic zombie compaction and lazy expiration on `Get`.
- **Monotonic Clock**: Expiration timestamps are stored as `int64` millisecond offsets from an epoch (`time.Since(epoch).Milliseconds()`), avoiding `time.Time` pointer/GC overhead and NTP clock jumps.
- **Optional Bounded Capacity**: `WithMaxEntries(n)` uses Redis-style 5-key random sampling eviction (expired first, then earliest-expiring, then oldest) with zero extra memory overhead.
- **Compile-Time Resource Cleanup (`EvictCache[K, V Evictable]`) & `Take`**: Plain `Cache[K, V]` accepts any `V` with zero eviction hook overhead (no reflection, no runtime type assertions). Use `NewEvict[K, V]` when `V` implements `Evictable` (`OnEvict(reason EvictReason)`) to guarantee lock-free, exactly-once cleanup on expiration, capacity eviction, deletion, replacement, or `Close()`. Use `Take(key)` to atomically remove and reclaim ownership without triggering `OnEvict`.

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

## Keyed Delayed Tasks (`EvictCache` + `EvictFunc` + `Take`)

Because `cachex` shares a single adaptive timer across a 3-tier sharded time wheel (`<= 5ms` precision, no tick interval to configure), `EvictCache[K, EvictFunc]` doubles as a lightweight keyed delayed-task scheduler—with O(1) schedule, reschedule/debounce (`TouchWithTTL`), silent cancel (`Take`), and graceful shutdown (`Close`):

```go
tasks := cachex.NewEvict[string, cachex.EvictFunc](
	cachex.WithWheelSize(600), // 10m 1s-slot wheel; longer delays use overflow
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

### Delayed Tasks: `cachex` vs `time.AfterFunc` (100,000 tasks)

Measured on Apple M6 (Go 1.27.5) with 100,000 keyed delayed tasks (`cachex`: 32 shards, 600-slot wheel vs `map[int]*time.Timer` + `sync.Mutex` + `time.AfterFunc`):

| Metric | `cachex` | `map + Mutex + time.AfterFunc` |
|---|---:|---:|
| Heap memory (100k pending tasks) | **+8.82 MB** (93 B/task) | +16.27 MB (171 B/task) |
| Live heap objects (GC scan pressure) | **+100,433** (~1 obj/task) | +200,261 (~2 objs/task) |
| Burst expiration (100k simultaneous): peak goroutines | **4** | 78,314 |
| Burst expiration (100k simultaneous): total time | **210.2 ms** | 217.1 ms |
| Single-threaded schedule / reschedule / cancel | 205 / 87 / 63 ns/op | **124 / 29 / 30 ns/op** |

`time.AfterFunc` is faster for small, uncontended, millisecond-precision timers, while `cachex` cuts memory and GC object count nearly in half, eliminates goroutine storms during burst expirations, and scales across cores via built-in sharding.

## Comparison with Other Go Caches

| Feature | `go-cache` | `ristretto` / `otter` | `bigcache` / `freecache` | `ttlcache` / `golang-lru` | **`cachex`** |
|---|---|---|---|---|---|
| **Focus** | Simple TTL cache | Max hit ratio (W-TinyLFU) | Off-GC `[]byte` ring buffer | Exact LRU / TTL | **Minimalist high-throughput TTL cache & delayed tasks** |
| **Concurrency** | Single global `RWMutex` | Async write buffer + shards | Sharded locks | Global or sharded lock | **Sharded `RWMutex` + 64B cache-line padding** |
| **Read-your-own-writes** | Yes | **No** (async/eventual) | Yes | Yes | **Yes (strong consistency, atomic `SetNX`/`Touch`/`Take`)** |
| **Expiration** | Periodic **O(N) full scan** | Background buckets/queues | Ring overwrite / fixed TTL | Heap / linked list (pointer-heavy) | **3-tier time wheel (<= 5ms near queue + 1s slots + idle-pre-sorted overflow)** |
| **Types & Serialization** | `any` (boxing) | Generics | `[]byte` only (needs marshal) | Generics | **Native `Cache[K comparable, V any]`, zero serialization** |
| **Dependencies & Size** | Light, legacy | Heavy (thousands of LOC) | Medium | Light–medium | **0 dependencies, ~500 LOC** |

## License

MIT — see [LICENSE](LICENSE).
