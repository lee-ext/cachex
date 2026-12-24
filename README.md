# cachex

`cachex` is a lightweight, zero-dependency, generic in-memory TTL cache and keyed delayed-task wheel for Go 1.27+.

## Features & Advantages

- **Zero dependencies & compact codebase (~600 LOC)**: Pure Go standard library (`hash/maphash.Comparable`, `slices.SortFunc`, `clear`, `iter.Seq2`, `math/bits`, `sync.WaitGroup.Go`), easy to audit and embed.
- **Nanosecond-level, zero-allocation hot paths**: ~12 ns parallel `Get`, ~19 ns single `Get`, ~24 ns `Set`—all **0 B/op, 0 allocs/op**, with zero serialization overhead for native Go types (`Cache[K comparable, V any]`).
- **Strong consistency (Read-Your-Own-Writes)**: Unlike async-buffer caches, every `Set`, `SetNX`, `Touch`, `Delete`, and `Take` is immediately visible to subsequent reads.
- **Zero-config `<= 5ms` expiration accuracy across any TTL (1ms to years)**: Combines a 5ms bitset sub-wheel (`[0, 1s)`), a fixed 1s wheel (`[1s, 1h)`), and an off-lock pre-sorted overflow slice (`> 1h`)—no tick interval to tune, no O(N) full-table cleanup scans, and **zero sorting inside shard locks**.
- **GC-friendly flat memory layout**: Contiguous slices with `clear()` and `int64` monotonic millisecond timestamps instead of pointer-heavy linked lists, trees, or per-entry `time.Timer` heaps—cutting memory by ~46% and GC object count by ~50% vs `time.AfterFunc` under 100k delayed tasks.
- **Zero goroutine storms under burst expirations**: 100,000 simultaneous expirations run smoothly on 1 scheduler goroutine (or a bounded `WithEvictWorkers(n)` batch pool) instead of spawning tens of thousands of `AfterFunc` goroutines.
- **Compile-time resource lifecycle (`EvictCache`) & ownership transfer (`Take`)**: Zero reflection and zero dynamic dispatch—plain `Cache[K, V]` has zero callback overhead, while `EvictCache[K, V Evictable[K]]` passes `key` directly to `OnEvict(key K, reason EvictReason)` for lock-free, exactly-once cleanup (`EvictExpired`, `EvictCapacity`, `EvictDeleted`, `EvictReplaced`, `EvictClosed`) and doubles as a zero-closure-alloc keyed delayed-task scheduler (`EvictFunc[K]` + `TouchWithTTL` + `Take`).

## Architecture & Design

- **Sharded `sync.RWMutex` + Cache-Line Padding**: Keys are partitioned across power-of-two shards using `hash/maphash.Comparable` (supporting any `K comparable` with hardware-accelerated hashing and zero third-party dependencies). Reads acquire only `RLock`—even single hot keys scale across all CPU cores without write-lock upgrades.
- **Single Adaptive Expiration Driver (Zero Tick Configuration, <= 5ms Precision)**: Only one lightweight background goroutine drives all shards on a fixed 1-second wheel tick (`m = 1000ms`), waking early on the exact occupied 5ms sub-wheel slot (`bits.TrailingZeros64` in O(1)) so callers never configure a scan interval while keeping expiration error within `<= 5ms`.
- **Zero In-Lock Sorting (3-Tier Architecture)**:
  - **5ms `subSlots` bitset wheel (`[0, 1s)`)**: 201 x 5ms slots + `[4]uint64` occupancy bitset give O(1) insert, O(1) next-wakeup lookup, same-5ms-slot overwrite dedup, and **zero sorting** under sub-second bursts.
  - **Fixed 1s `slots` (`[1s, 1h)`)**: Medium-term TTLs land directly in O(1) floor-indexed wheel slots. High-frequency overwrites within the same 1s bucket reuse the slot entry with zero zombie buildup; fractional-second remainders promote seamlessly into `subSlots` in O(1) when their 1s slot arrives.
  - **Off-lock pre-sorted `overflow` (`> 1h`)**: Long TTLs append in O(1) and are detached during idle ticks, **sorted completely outside the shard lock** (zero read/write lock contention), and merged back before wheel revolution.
  - Versioned entries (`version uint64`) eliminate O(N) removal scans on overwrite/delete, with automatic zombie compaction and lazy expiration on `Get`.
- **Monotonic Clock**: Expiration timestamps are stored as `int64` millisecond offsets from an epoch (`time.Since(epoch).Milliseconds()`), avoiding `time.Time` pointer/GC overhead and NTP clock jumps.
- **Optional Bounded Capacity**: `WithMaxEntries(n)` uses Redis-style 5-key random sampling eviction (expired first, then earliest-expiring, then oldest) with zero extra memory overhead.
- **Compile-Time Resource Cleanup (`EvictCache[K, V Evictable[K]]`) & `Take`**: Plain `Cache[K, V]` accepts any `V` with zero eviction hook overhead (no reflection, no runtime type assertions). Use `NewEvict[K, V]` when `V` implements `Evictable[K]` (`OnEvict(key K, reason EvictReason)`) to guarantee lock-free, exactly-once cleanup on expiration, capacity eviction, deletion, replacement, or `Close()`. Use `Take(key)` to atomically remove and reclaim ownership without triggering `OnEvict`.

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

## Keyed Delayed Tasks (`EvictCache` + `EvictFunc[K]` + `Take`)

Because `cachex` shares a single adaptive timer across a 3-tier sharded time wheel (`<= 5ms` precision, no tick interval to configure), `EvictCache[K, EvictFunc[K]]` doubles as a lightweight keyed delayed-task scheduler—with O(1) schedule, reschedule/debounce (`TouchWithTTL`), silent cancel (`Take`), graceful shutdown (`Close`), and zero per-task closure allocations when reusing a stateless handler:

```go
tasks := cachex.NewEvict[string, cachex.EvictFunc[string]](
	cachex.WithWheelSize(600),                      // 10m 1s-slot wheel; longer delays use overflow
	cachex.WithEvictWorkers(runtime.GOMAXPROCS(0)), // optional bounded batch worker pool for burst expirations
)
defer tasks.Close()

// Reuse one stateless handler across all tasks (0 closure allocations per Set).
var onAckTimeout cachex.EvictFunc[string] = func(msgID string, reason cachex.EvictReason) {
	if reason == cachex.EvictExpired {
		fmt.Println("ACK timeout for", msgID)
	}
}

// Schedule a delayed task (e.g., message ACK timeout).
tasks.SetWithTTL("ack:msg-1001", onAckTimeout, 5*time.Second)

// Reschedule / debounce without allocating a new timer.
tasks.TouchWithTTL("ack:msg-1001", 10*time.Second)

// ACK arrived: cancel silently without invoking OnEvict.
tasks.Take("ack:msg-1001")
```

> **Warning**: Avoid synchronous slow or blocking operations (network I/O, RPC, DB writes) inside `OnEvict` / `EvictFunc` — spawn a separate goroutine or push to an async queue for slow work, and enable `WithEvictWorkers(n)` when thousands of tasks may expire simultaneously.

## Benchmarks

Apple M6 (12 cores), Go 1.27, `go test -bench . -benchmem`:

```text
BenchmarkCacheSet-12                  24.31 ns/op    0 B/op    0 allocs/op
BenchmarkCacheGet-12                  19.38 ns/op    0 B/op    0 allocs/op
BenchmarkCacheParallelGet-12          12.82 ns/op    0 B/op    0 allocs/op
BenchmarkCacheParallelHotKeyGet-12    67.35 ns/op    0 B/op    0 allocs/op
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
| **Expiration** | Periodic **O(N) full scan** | Background buckets/queues | Ring overwrite / fixed TTL | Heap / linked list (pointer-heavy) | **5ms bitset sub-wheel + 1s wheel + off-lock pre-sorted overflow** |
| **Types & Serialization** | `any` (boxing) | Generics | `[]byte` only (needs marshal) | Generics | **Native `Cache[K comparable, V any]`, zero serialization** |
| **Dependencies & Size** | Light, legacy | Heavy (thousands of LOC) | Medium | Light–medium | **0 dependencies, ~600 LOC** |

## License

MIT — see [LICENSE](LICENSE).
