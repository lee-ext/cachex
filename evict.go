package cachex

// EvictReason describes why a cache entry was removed.
type EvictReason uint8

const (
	// EvictExpired indicates the entry's TTL elapsed.
	EvictExpired EvictReason = iota + 1
	// EvictCapacity indicates the entry was evicted to stay within WithMaxEntries.
	EvictCapacity
	// EvictDeleted indicates the entry was explicitly removed via Delete, Clear,
	// or a non-positive TTL (other than NoTTL).
	EvictDeleted
	// EvictReplaced indicates a live entry was overwritten by Set or SetWithTTL.
	EvictReplaced
	// EvictClosed indicates a live entry was drained during Cache.Close.
	EvictClosed
)

// String returns a human-readable name for the eviction reason.
func (r EvictReason) String() string {
	switch r {
	case EvictExpired:
		return "expired"
	case EvictCapacity:
		return "capacity"
	case EvictDeleted:
		return "deleted"
	case EvictReplaced:
		return "replaced"
	case EvictClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// Evictable is implemented by value types stored in EvictCache to release
// resources when an entry leaves the cache.
//
// OnEvict is always invoked outside shard locks (safe to call back into the
// cache) and is guaranteed to run at most once per stored entry.
//
// WARNING: Do NOT perform synchronous slow or blocking operations (such as
// network I/O, RPC calls, database writes, or disk flushes) inside OnEvict, as
// they will stall the caller or delay the <= 5ms expiration scheduler. Spawn a
// dedicated goroutine / push to an async queue for slow work, or configure
// WithEvictWorkers for burst expirations.
type Evictable[K comparable] interface {
	OnEvict(key K, reason EvictReason)
}

// EvictFunc adapts a function to Evictable[K] (like http.HandlerFunc).
// Because key is passed to the callback, a single stateless EvictFunc[K] can
// be reused across all delayed tasks with zero per-task closure allocations.
//
// WARNING: Avoid synchronous slow or blocking work inside the function; spawn
// a separate goroutine (or push to an async queue) for slow operations.
type EvictFunc[K comparable] func(key K, reason EvictReason)

// OnEvict invokes f(key, reason) if f is non-nil.
func (f EvictFunc[K]) OnEvict(key K, reason EvictReason) {
	if f != nil {
		f(key, reason)
	}
}

type evictedEntry[K comparable, V any] struct {
	key    K
	value  V
	reason EvictReason
}
