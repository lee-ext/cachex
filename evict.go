package cachex

import "reflect"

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

// Evictable can be implemented by cached value types V to release resources
// when an entry leaves the cache.
//
// OnEvict is always invoked outside shard locks (safe to call back into Cache)
// and is guaranteed to run at most once per stored entry. Keep OnEvict
// lightweight and non-blocking; offload slow I/O to another goroutine.
type Evictable interface {
	OnEvict(reason EvictReason)
}

// EvictFunc adapts a function to Evictable (like http.HandlerFunc).
type EvictFunc func(reason EvictReason)

// OnEvict invokes f(reason) if f is non-nil.
func (f EvictFunc) OnEvict(reason EvictReason) {
	if f != nil {
		f(reason)
	}
}

type evictedEntry[V any] struct {
	value  V
	reason EvictReason
}

func hasEvictHook[V any]() bool {
	var zero V
	if _, ok := any(zero).(Evictable); ok {
		return true
	}
	// If V is itself an interface type (e.g. any), concrete values stored in it
	// may implement Evictable dynamically.
	t := reflect.TypeFor[V]()
	return t != nil && t.Kind() == reflect.Interface
}

func notifyEvict[V any](value V, reason EvictReason) {
	if e, ok := any(value).(Evictable); ok {
		e.OnEvict(reason)
	}
}
