package cachex

// EvictReason describes why a cache entry was removed.
type EvictReason uint8

const (
	// EvictExpired indicates the entry's TTL elapsed.
	EvictExpired EvictReason = iota + 1
	// EvictCapacity indicates the entry was evicted to stay within MaxEntries.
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

type evictedEntry[K comparable, V any] struct {
	key    K
	value  V
	reason EvictReason
}

// notifyIsolated invokes onEvict and recovers any panic so a failing callback
// on a background expiration goroutine or during Close cannot crash the process
// or prevent remaining entries from being notified.
func (e evictedEntry[K, V]) notifyIsolated(onEvict func(K, V, EvictReason)) {
	defer func() {
		_ = recover()
	}()
	onEvict(e.key, e.value, e.reason)
}
