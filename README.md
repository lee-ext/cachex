# cachex

`cachex` is a lightweight, zero-dependency, generic in-memory TTL cache and keyed delayed-task wheel for Go 1.27+.

## Features & Advantages

- **Zero dependencies & minimal API**: Pure Go standard library (`hash/maphash.Comparable`, `slices.SortFunc`, `clear`, `iter.Seq2`, `math/bits`, `sync.WaitGroup.Go`). Compact ~2k LOC codebase with minimal public types: `Cache[K, V]` (configured via `Builder[K, V]`), `TTLScope[K, V]`, and `EvictReason`.
- **Nanosecond-level, zero-allocation hot paths**: ~10–12 ns parallel `Get`, ~18 ns single `Get`, ~25 ns `Set`—all **0 B/op, 0 allocs/op**, with zero serialization overhead for native Go types (`Cache[K comparable, V any]`).
- **Strong consistency (Read-Your-Own-Writes)**: Unlike async-buffer caches, every `Set`, `SetIf`, `Touch`, `TouchIf`, `GetMutWith`, `Delete`, and `Take` is immediately visible to subsequent reads.
- **Zero-config 5ms sub-wheel granularity across any TTL (1ms to years)**: Combines a 5ms bitset sub-wheel (`[0, 1s)`), a fixed 1s wheel (`[1s, 1h)`), and a pre-sorted overflow slice (`> 1h`)—no tick interval to tune, no O(N) full-table cleanup scans, and **zero hot-path sorting** (actual callback latency depends on OS scheduling, lock contention, and callback load).
- **GC-friendly flat memory layout**: Contiguous slices with `clear()` and `int64` monotonic millisecond timestamps instead of pointer-heavy linked lists, trees, or per-entry `time.Timer` heaps—cutting memory by ~46% and GC object count by ~50% vs `time.AfterFunc` under 100k delayed tasks.
- **Zero goroutine storms under burst expirations**: 100,000 simultaneous expirations run smoothly on 1 scheduler goroutine (or a bounded `.EvictWorkers(n)` batch pool) instead of spawning tens of thousands of `AfterFunc` goroutines.
- **Unified resource cleanup (`.OnEvict`) & ownership transfer (`Take`)**: Register one `.OnEvict(func(key K, value V, reason EvictReason))` callback on `Builder[K, V]` to capture shared context once and receive lock-free, exactly-once cleanup (`EvictExpired`, `EvictCapacity`, `EvictDeleted`, `EvictReplaced`, `EvictClosed`). Plain caches without `.OnEvict` skip all eviction tracking, while `Cache[K, struct{}]` (0-byte value) doubles as a zero-closure-alloc keyed delayed-task scheduler.

## Architecture & Design

- **Sharded `sync.RWMutex` + 128B Cache-Line Isolation**: Keys are partitioned across power-of-two shards using `hash/maphash.Comparable` (supporting any `K comparable` with hardware-accelerated hashing and zero third-party dependencies), with 128-byte cache-line isolation on both each shard and the scheduler wakeup state in `Cache` to prevent false sharing on both x86-64 (64B) and Apple Silicon (128B). Reads acquire only `RLock`—even single hot keys scale across all CPU cores without write-lock upgrades.
- **Single Adaptive Expiration Driver (Zero Tick Configuration)**: Only one lightweight background goroutine drives all shards on a fixed 1-second wheel tick (`m = 1000ms`), skipping write locks on `NoTTL`-only shards and waking early on the exact occupied 5ms sub-wheel slot (`bits.TrailingZeros64` in O(1) + Dekker wakeup protocol). Actual callback latency depends on OS scheduling, lock contention, and callback load.
- **3-Tier Lazy Time Wheel (Zero Hot-Path Sorting)**:
  - **5ms `subSlots` bitset wheel (`[0, 1s)`)**: Lazily allocated 201 x 5ms slots + `[4]uint64` occupancy bitset give O(1) insert, O(1) next-wakeup lookup, same-5ms-slot overwrite dedup (preserved across 1s -> 5ms and `overflow` -> 5ms promotions), small buffer reuse, and **zero sorting** under sub-second bursts.
  - **Fixed 1s `slots` (`[1s, 1h)`)**: Lazily allocated O(1) floor-indexed wheel slots that release each drained slot's backing slice immediately (and free the slot array on `Clear()` / `Close()`). Same-bucket overwrites (including after `overflow` -> 1s promotion) reuse the slot entry with zero zombie buildup; fractional-second remainders promote seamlessly into `subSlots` in O(1). Cross-bucket overwrites / `Touch` retain a stale key copy in the old slot until that slot drains (for long-TTL + frequent-`Touch` workloads, configure a smaller `.WheelSize`).
  - **Pre-sorted `overflow` (`> 1h`)**: Long TTLs append in O(1), are detached and pre-sorted outside the shard lock on idle ticks and in the pre-revolution window (with an in-lock fallback sort only if unsorted entries remain at revolution), drop stale zombies before promoting into lower tiers, and guard merges with `epochGen`.
  - Versioned entries (`version uint64`) eliminate O(N) removal scans on overwrite/delete, with automatic overflow zombie compaction and lazy expiration on `Get`.
- **Monotonic Clock**: Expiration timestamps are stored as `int64` millisecond offsets from an epoch (`time.Since(epoch).Milliseconds()`), avoiding `time.Time` pointer/GC overhead and NTP clock jumps. Timed writes and renewals read the clock under the shard write lock so lock-wait time does not consume short TTLs, while `NoTTL` writes defer clock reads unless needed. `Take` and `Delete` check deadlines before overflow compaction.
- **Optional Bounded Capacity**: `.MaxEntries(n)` gives each shard a quota of `ceil(n / shards)` (approximate global limit, not strict LRU) and samples up to 5 entries (expired first, then earliest-expiring, then oldest version) with zero extra memory overhead.
- **Unified Resource Cleanup (`.OnEvict`) & `Take`**: Configure `.OnEvict(fn)` on `Builder[K, V]` to receive `(key, value, reason)` outside shard locks at most once per entry. Foreground mutations (`Set`, `SetIf`, `Touch`, `TouchIf`, `GetMutWith`, `Delete`, `Clear`, `Close`) invoke `OnEvict` synchronously on the calling goroutine, while background expirations run on the scheduler goroutine or an optional bounded batch worker pool via `.EvictWorkers(n)` (a full queue backpressures the scheduler and workers may complete callbacks out of order). Background timer and `Close()` callbacks isolate panics per entry, while ordinary mutations propagate panics. Use `Take(key)` to atomically remove and reclaim ownership without triggering `OnEvict`. Plain caches without `.OnEvict` skip all eviction tracking.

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
	c := cachex.NewBuilder[string, string]().
		Shards(32).
		DefaultTTL(5 * time.Minute).
		WheelSize(3600).
		MaxEntries(100_000).
		Build()
	defer c.Close()

	c.Set("user:42", "alice")                                                // uses default TTL (5m)
	c.WithTTL(30 * time.Second).Set("user:43", "bob")                        // explicit TTL via reusable scope
	c.WithTTL(cachex.NoTTL).Set("config:v1", "prod")                         // never expires (-1)
	c.SetIf("msg:1001", "dedup", func(_ string, exists bool) bool { return !exists }) // atomic insert-if-absent
	c.Touch("user:42")                                                       // renew with default TTL
	c.TouchIf("user:42", func(v string) bool { return v == "alice" })        // atomic conditional renew
	c.GetMutWith("user:42", func(v string) (string, int) { v += "!"; return v, len(v) }) // atomic zero-alloc update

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
> - Passing `0` or any other non-positive duration via `WithTTL(...)` treats the entry as immediately expired (`Set`/`Touch`/`TouchIf` delete any matching existing entry; `SetIf` returns `false` without storing or deleting).
> - Calling `Set`, `SetIf`, `Touch`, or `TouchIf` directly on `Cache` without configuring `.DefaultTTL(...)` panics (fail-fast).

## Keyed Delayed Tasks (`Cache[K, struct{}]` / `Cache[K, Payload]` + `.OnEvict` + `Take`)

Because `cachex` shares a single adaptive timer across a 3-tier sharded time wheel (5ms sub-wheel granularity, zero hot-path sorting, no tick interval to configure), `Cache[K, struct{}]` (0-byte value) or `Cache[K, Payload]` with `.OnEvict(...)` doubles as a lightweight keyed delayed-task scheduler with zero per-task closure allocations:

```go
tasks := cachex.NewBuilder[string, struct{}]().
	WheelSize(600).                         // 10m 1s-slot wheel; longer delays use overflow
	EvictWorkers(runtime.GOMAXPROCS(0)).    // optional bounded batch worker pool for burst expirations
	OnEvict(func(msgID string, _ struct{}, reason cachex.EvictReason) {
		if reason == cachex.EvictExpired {
			fmt.Println("ACK timeout for", msgID)
		}
	}).
	Build()
defer tasks.Close()

// Schedule delayed tasks via a reusable zero-allocation TTL scope.
ack := tasks.WithTTL(5 * time.Second)
ack.Set("ack:msg-1001", struct{}{})

// Reschedule / debounce without allocating a new timer.
tasks.WithTTL(10 * time.Second).Touch("ack:msg-1001")

// ACK arrived: cancel silently without invoking OnEvict.
tasks.Take("ack:msg-1001")
```

> **Warning**: Keep `OnEvict` short and **never call `Close()` on the same `Cache` from inside `OnEvict`**. Avoid synchronous slow or blocking operations (network I/O, RPC, DB writes) inside `OnEvict` — spawn a separate goroutine or push to an async queue for slow work, and enable `.EvictWorkers(n)` when thousands of tasks may expire simultaneously.

## Benchmarks

Apple M6 (12 cores), Go 1.27, `go test -bench . -benchmem`:

```text
BenchmarkCacheSet-12                  23.64 ns/op    0 B/op    0 allocs/op
BenchmarkCacheGet-12                  17.54 ns/op    0 B/op    0 allocs/op
BenchmarkCacheParallelGet-12          12.43 ns/op    0 B/op    0 allocs/op
BenchmarkCacheParallelHotKeyGet-12    67.43 ns/op    0 B/op    0 allocs/op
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
| **Concurrency** | Single global `RWMutex` | Async write buffer + shards | Sharded locks | Global or sharded lock | **Sharded `RWMutex` + 128B cache-line padding** |
| **Read-your-own-writes** | Yes | **No** (async/eventual) | Yes | Yes | **Yes (strong consistency, atomic `SetIf`/`TouchIf`/`GetMutWith`/`Take`)** |
| **Expiration** | Periodic **O(N) full scan** | Background buckets/queues | Ring overwrite / fixed TTL | Heap / linked list (pointer-heavy) | **5ms bitset sub-wheel + 1s wheel + off-lock pre-sorted overflow** |
| **Types & Serialization** | `any` (boxing) | Generics | `[]byte` only (needs marshal) | Generics | **Native `Cache[K comparable, V any]`, zero serialization** |
| **Dependencies & Size** | Light, legacy | Heavy (thousands of LOC) | Medium | Light–medium | **0 dependencies, ~2k LOC** |

## License

MIT — see [LICENSE](LICENSE).
