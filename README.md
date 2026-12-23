# cachex

`cachex` is a lightweight, zero-dependency, generic in-memory TTL cache for Go 1.27+.

## Design

- **Sharded `sync.RWMutex` + Cache-Line Padding**: Keys are partitioned across power-of-two shards using `hash/maphash.Comparable` (supporting any `K comparable` with hardware-accelerated hashing and zero third-party dependencies). Reads acquire only `RLock`—even single hot keys scale across all CPU cores without write-lock upgrades.
- **Single Background Expiration Driver**: Only one lightweight background goroutine and one `time.Ticker` advance all shards' expiration wheels, avoiding per-shard goroutine overhead.
- **Single-Layer Time Wheel + Overflow Lazily-Sorted Slice**:
  - Near-term TTLs (default: within 1 hour across 3600 x 1s slots) are placed directly into O(1) wheel slots.
  - Long TTLs beyond one wheel revolution are appended to an overflow slice in O(1) (`sorted = false`) and lazily sorted in **descending** `expireAt` order on wheel revolution, popping promotable/expired items from the tail with `clear(s[cut:])` and `s = s[:cut]`.
  - Versioned entries (`version uint64`) eliminate O(N) removal scans on overwrite/delete, with automatic zombie compaction and lazy expiration on `Get`.
- **Monotonic Clock**: Expiration timestamps are stored as `int64` nanosecond offsets from an epoch (`time.Since(epoch)`), avoiding `time.Time` pointer/GC overhead and NTP clock jumps.
- **Optional Bounded Capacity**: `WithMaxEntries(n)` uses Redis-style 5-key random sampling eviction (expired first, then earliest-expiring, then oldest) with zero extra memory overhead.
- **Resource Cleanup (`Evictable`)**: If `V` implements `OnEvict(reason EvictReason)`, it is invoked outside shard locks (exactly once per entry) on expiration, capacity eviction, deletion, replacement, or `Close()`. Plain value types incur zero overhead.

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

	c.Set("user:42", "alice")                               // uses default TTL (5m)
	c.SetWithTTL("user:43", "bob", 30*time.Second)          // explicit TTL
	c.SetWithTTL("config:v1", "prod", cachex.NoTTL)    		// never expires (-1)
	c.Touch("user:42")                                      // renew with default TTL

	if name, ok := c.Get("user:42"); ok {
		fmt.Println("hit:", name)
	}

	for k, v := range c.All() {
		fmt.Println(k, "=", v)
	}
}
```
