package cachex

import (
	"hash/maphash"
	"iter"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Cache is a concurrent, sharded in-memory TTL cache and keyed delayed-task
// wheel backed by per-shard sync.RWMutex, a fixed 1-second time wheel paired
// with a 5ms bitset sub-wheel (zero hot-path sorting; actual callback latency
// depends on OS scheduling, lock contention, and callback load), and a
// pre-sorted overflow slice (detached off-lock on idle ticks and in the
// pre-revolution window, with an in-lock fallback sort only if unsorted entries
// remain at revolution).
//
// Configure Builder.OnEvict to handle evicted entries (or run keyed delayed
// tasks with Cache[K, struct{}] or Cache[K, Payload]). Plain caches without
// OnEvict skip all eviction tracking.
//
// Always call Close when done to stop background goroutines.
type Cache[K comparable, V any] struct {
	// Read-only (or write-once) hot fields accessed by every Get/Set.
	seed          maphash.Seed
	shards        []shard[K, V]
	mask          uint64
	closed        atomic.Bool
	defaultTTL    time.Duration
	hasDefaultTTL bool
	epoch         time.Time
	onEvict       func(K, V, EvictReason)

	// Isolate mutated scheduler state from hot read-only fields across 64B/128B cache lines.
	_ [128]byte

	nextWakeupMs atomic.Int64
	wakeCh       chan struct{}

	evictCh  chan []evictedEntry[K, V]
	workerWG sync.WaitGroup

	closeOnce sync.Once
	stopCh    chan struct{}
	wg        sync.WaitGroup
}

// New creates and starts a new Cache with default settings.
// Equivalent to NewBuilder[K, V]().Build().
func New[K comparable, V any]() *Cache[K, V] {
	return NewBuilder[K, V]().Build()
}

func newCache[K comparable, V any](rawCfg config, onEvict func(K, V, EvictReason)) *Cache[K, V] {
	cfg := rawCfg.normalize()
	epoch := time.Now()
	maxPerShard := 0
	if cfg.maxEntries > 0 {
		maxPerShard = max(1, (cfg.maxEntries+cfg.shards-1)/cfg.shards)
	}

	c := &Cache[K, V]{
		seed:          maphash.MakeSeed(),
		shards:        make([]shard[K, V], cfg.shards),
		mask:          uint64(cfg.shards - 1),
		epoch:         epoch,
		defaultTTL:    cfg.defaultTTL,
		hasDefaultTTL: cfg.hasDefaultTTL,
		onEvict:       onEvict,
		wakeCh:        make(chan struct{}, 1),
		stopCh:        make(chan struct{}),
	}
	notifyEarly := c.notifyEarly
	for i := range c.shards {
		c.shards[i].init(epoch, cfg, maxPerShard, onEvict, notifyEarly)
	}

	if onEvict != nil && cfg.evictWorkers > 0 {
		bufSize := max(cfg.evictWorkers*4, 64)
		c.evictCh = make(chan []evictedEntry[K, V], bufSize)
		for range cfg.evictWorkers {
			c.workerWG.Go(c.evictWorkerLoop)
		}
	}

	c.wg.Go(c.tickLoop)
	return c
}

func (c *Cache[K, V]) evictWorkerLoop() {
	for batch := range c.evictCh {
		for _, item := range batch {
			item.notifyIsolated(c.onEvict)
		}
	}
}

func (c *Cache[K, V]) dispatchEvicted(buf []evictedEntry[K, V]) []evictedEntry[K, V] {
	if len(buf) == 0 {
		return buf
	}
	if c.evictCh == nil {
		for _, item := range buf {
			item.notifyIsolated(c.onEvict)
		}
	} else {
		for start := 0; start < len(buf); start += evictWorkerChunkSize {
			end := min(start+evictWorkerChunkSize, len(buf))
			c.evictCh <- slices.Clone(buf[start:end])
		}
	}
	clear(buf)
	if cap(buf) > slotShrinkCapThreshold {
		return nil
	}
	return buf[:0]
}

func (c *Cache[K, V]) notifyEarly(fireMs int64) {
	next := c.nextWakeupMs.Load()
	if next > 0 && fireMs >= next {
		return
	}
	select {
	case c.wakeCh <- struct{}{}:
	default:
	}
}

func (c *Cache[K, V]) tickLoop() {
	nextWheelMs := int64(fixedTickMs)
	timer := time.NewTimer(fixedTick)
	defer timer.Stop()

	var evictBuf []evictedEntry[K, V]
	for {
		now := nowMs(c.epoch)
		wheelDue := now >= nextWheelMs
		if wheelDue {
			steps := (now-nextWheelMs)/fixedTickMs + 1
			nextWheelMs += steps * fixedTickMs
		}

		earliest := nextWheelMs
		for i := range c.shards {
			if c.closed.Load() {
				return
			}
			s := &c.shards[i]
			if wheelDue {
				if s.hasTimed.Load() {
					evictBuf = s.onWheelTick(now, evictBuf, c.dispatchEvicted)
				}
			} else if ne := s.nextEarlyMs.Load(); ne > 0 && ne <= now {
				evictBuf = s.onEarlyTick(now, evictBuf, c.dispatchEvicted)
			}
			if ne := s.nextEarlyMs.Load(); ne > 0 && ne < earliest {
				earliest = ne
			}
		}

		// Drain any stale wakeup signal BEFORE publishing nextWakeupMs and
		// running the Dekker re-scan so concurrent Sets afterwards are never missed
		// and earlier Sets do not cause a redundant wakeup.
		select {
		case <-c.wakeCh:
		default:
		}

		// Publish earliest wakeup target, then re-scan shards' nextEarlyMs
		// (Dekker store-load ordering) so concurrent Sets never miss a wakeup.
		c.nextWakeupMs.Store(earliest)
		for i := range c.shards {
			if ne := c.shards[i].nextEarlyMs.Load(); ne > 0 && ne < earliest {
				earliest = ne
				c.nextWakeupMs.Store(earliest)
			}
		}

		delayMs := earliest - nowMs(c.epoch)
		if delayMs <= 0 {
			select {
			case <-c.stopCh:
				return
			default:
				continue
			}
		}

		timer.Reset(time.Duration(delayMs) * time.Millisecond)

		select {
		case <-c.stopCh:
			return
		case <-timer.C:
		case <-c.wakeCh:
			timer.Stop()
		}
	}
}

func (c *Cache[K, V]) shardFor(key K) *shard[K, V] {
	h := maphash.Comparable(c.seed, key)
	return &c.shards[h&c.mask]
}

func (c *Cache[K, V]) requireDefaultTTL() {
	if !c.hasDefaultTTL {
		panic("cachex: default TTL not configured; use Builder.DefaultTTL or Cache.WithTTL")
	}
}

// WithTTL returns a lightweight, immutable TTLScope bound to an explicit ttl
// for subsequent Set, SetIf, Touch, and TouchIf operations.
// Pass a positive duration, NoTTL (-1), or 0 (immediate expiration).
// The returned scope is a small value type safe for concurrent reuse.
func (c *Cache[K, V]) WithTTL(ttl time.Duration) TTLScope[K, V] {
	return TTLScope[K, V]{cache: c, ttl: ttl}
}

// Set stores key with value using the cache's default TTL.
// It panics if Builder.DefaultTTL was not configured.
func (c *Cache[K, V]) Set(key K, value V) {
	c.requireDefaultTTL()
	c.WithTTL(c.defaultTTL).Set(key, value)
}

// SetIf atomically evaluates pred(old, exists) under the shard write lock and
// stores key with value using the default TTL only if pred returns true.
// Absent or lazily expired entries are passed to pred as (zero, false).
// For example, insert-if-absent is:
//
//	c.SetIf(k, v, func(_ V, exists bool) bool { return !exists })
//
// Keep pred short and never call any method on the same Cache inside pred
// (to avoid write-lock deadlock).
// It panics if Builder.DefaultTTL was not configured or if pred is nil.
func (c *Cache[K, V]) SetIf(key K, value V, pred func(old V, exists bool) bool) bool {
	c.requireDefaultTTL()
	return c.WithTTL(c.defaultTTL).SetIf(key, value, pred)
}

// Touch renews the expiration of an existing live key using the cache's default TTL
// without replacing its value. It reports whether the key existed.
// It panics if Builder.DefaultTTL was not configured.
func (c *Cache[K, V]) Touch(key K) bool {
	c.requireDefaultTTL()
	return c.WithTTL(c.defaultTTL).Touch(key)
}

// TouchIf atomically evaluates pred(value) for an existing live key under the
// shard write lock and renews its expiration using the default TTL only if pred
// returns true. Absent or lazily expired keys return false without calling pred.
//
// Keep pred short and never call any method on the same Cache inside pred
// (to avoid write-lock deadlock).
// It panics if Builder.DefaultTTL was not configured or if pred is nil.
func (c *Cache[K, V]) TouchIf(key K, pred func(value V) bool) bool {
	c.requireDefaultTTL()
	return c.WithTTL(c.defaultTTL).TouchIf(key, pred)
}

// Get retrieves the value for key. It returns (zero, false) if the key is
// absent, expired, or the cache has been closed.
func (c *Cache[K, V]) Get(key K) (V, bool) {
	value, _, ok := c.GetWithTTL(key)
	return value, ok
}

// GetWithTTL retrieves the value and remaining TTL for key.
// For entries that never expire, the returned duration is NoTTL (-1) and ok is true.
// For absent or expired entries, it returns (zero, 0, false).
func (c *Cache[K, V]) GetWithTTL(key K) (V, time.Duration, bool) {
	var zero V
	if c.closed.Load() {
		return zero, 0, false
	}
	return c.shardFor(key).get(key)
}

// GetWith reads the value for a live key under a shared shard read lock and
// returns fn(value). It is safe for reading composite values containing maps or
// slices concurrently with GetMutWith without leaking the shard lock.
//
// Keep fn short, do not mutate reference fields inside fn, and never call
// mutating methods on the same Cache inside fn (to avoid read-to-write lock
// deadlock). Panics if fn is nil.
func (c *Cache[K, V]) GetWith[R any](key K, fn func(value V) R) (R, bool) {
	if fn == nil {
		panic("cachex: nil callback")
	}
	var zero R
	if c.closed.Load() {
		return zero, false
	}
	return c.shardFor(key).getWith(key, fn)
}

// GetMutWith updates the value for a live key under an exclusive shard write
// lock without changing TTL or triggering EvictReplaced. The callback receives
// the current value, returns the updated value to store back along with a
// result R, and incurs zero heap allocations.
//
// Returns (zero, false) without calling fn if key is absent, lazily expired
// (which removes the expired entry and fires EvictExpired outside the shard
// lock), or closed.
//
// WARNING: Keep fn short and pure in-memory, and NEVER call any method on the
// same Cache inside fn (to avoid write-lock deadlock). Panics if fn is nil.
func (c *Cache[K, V]) GetMutWith[R any](key K, fn func(value V) (V, R)) (R, bool) {
	if fn == nil {
		panic("cachex: nil callback")
	}
	var zero R
	if c.closed.Load() {
		return zero, false
	}
	return c.shardFor(key).getMutWith(key, fn)
}

// Has reports whether key is currently present and not expired.
func (c *Cache[K, V]) Has(key K) bool {
	if c.closed.Load() {
		return false
	}
	return c.shardFor(key).has(key)
}

// Take atomically removes and returns the live value for key without invoking
// OnEvict, transferring ownership back to the caller.
// If key is absent or already expired, it returns (zero, false) and notifies
// OnEvict(key, value, EvictExpired) if a lazily expired entry was removed.
func (c *Cache[K, V]) Take(key K) (V, bool) {
	var zero V
	if c.closed.Load() {
		return zero, false
	}
	return c.shardFor(key).take(key)
}

// Delete removes key from the cache.
func (c *Cache[K, V]) Delete(key K) {
	if c.closed.Load() {
		return
	}
	c.shardFor(key).delete(key)
}

// Clear removes all entries and resets expiration state across all shards.
func (c *Cache[K, V]) Clear() {
	if c.closed.Load() {
		return
	}
	for i := range c.shards {
		c.shards[i].clear(EvictDeleted)
	}
}

// Len returns the approximate number of entries across all shards in O(shards)
// time. Reads hide expired entries immediately, though they may still count
// toward Len until removed by the time wheel or a mutation.
func (c *Cache[K, V]) Len() int {
	if c.closed.Load() {
		return 0
	}
	total := 0
	for i := range c.shards {
		total += c.shards[i].len()
	}
	return total
}

// All returns an iterator over all live key-value pairs across all shards.
// Each shard is snapshotted under a read lock so user iteration never holds locks.
func (c *Cache[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		if c.closed.Load() {
			return
		}
		for i := range c.shards {
			for _, item := range c.shards[i].snapshot() {
				if !yield(item.key, item.value) {
					return
				}
			}
		}
	}
}

// Close stops the background expiration goroutine, waits for any in-flight
// eviction workers to complete, and clears all shards. If OnEvict was
// configured, remaining entries are drained and notified with EvictClosed
// (or EvictExpired if already past their TTL).
// Calling Close more than once is safe and idempotent.
func (c *Cache[K, V]) Close() {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		close(c.stopCh)
		c.wg.Wait()
		if c.evictCh != nil {
			close(c.evictCh)
			c.workerWG.Wait()
		}
		for i := range c.shards {
			c.shards[i].close()
		}
	})
}

// TTLScope is a lightweight, immutable, zero-allocation view of a Cache bound
// to an explicit TTL, created via Cache.WithTTL.
// It is safe to copy and reuse concurrently across goroutines.
type TTLScope[K comparable, V any] struct {
	cache *Cache[K, V]
	ttl   time.Duration
}

// Set stores key with value using this scope's TTL.
// Passing 0 or any other non-positive TTL (other than NoTTL) treats the entry
// as immediately expired: it is not stored and any existing entry is deleted.
func (s TTLScope[K, V]) Set(key K, value V) {
	if s.cache == nil || s.cache.closed.Load() {
		return
	}
	s.cache.shardFor(key).set(key, value, s.ttl)
}

// SetIf atomically evaluates pred(old, exists) under the shard write lock and
// stores key with value using this scope's TTL only if pred returns true.
// Absent or lazily expired entries are passed to pred as (zero, false).
// Passing 0 or another non-positive TTL (other than NoTTL) returns false
// without calling pred or mutating the cache.
//
// Keep pred short and never call any method on the same Cache inside pred.
// Panics if pred is nil.
func (s TTLScope[K, V]) SetIf(key K, value V, pred func(old V, exists bool) bool) bool {
	if pred == nil {
		panic("cachex: nil predicate")
	}
	if s.cache == nil || s.cache.closed.Load() {
		return false
	}
	return s.cache.shardFor(key).setIf(key, value, s.ttl, pred)
}

// Touch updates the TTL of an existing live key to this scope's TTL without
// replacing its value. Pass NoTTL (-1) to remove expiration, or 0 to expire
// (delete) the key immediately. Reports whether the key existed.
func (s TTLScope[K, V]) Touch(key K) bool {
	if s.cache == nil || s.cache.closed.Load() {
		return false
	}
	return s.cache.shardFor(key).touch(key, s.ttl)
}

// TouchIf atomically evaluates pred(value) for an existing live key under the
// shard write lock and updates its TTL to this scope's TTL only if pred returns
// true. Passing 0 (or another non-positive TTL other than NoTTL) atomically
// deletes key if it is live and satisfies pred. Absent or lazily expired keys
// return false without calling pred.
//
// Keep pred short and never call any method on the same Cache inside pred.
// Panics if pred is nil.
func (s TTLScope[K, V]) TouchIf(key K, pred func(value V) bool) bool {
	if pred == nil {
		panic("cachex: nil predicate")
	}
	if s.cache == nil || s.cache.closed.Load() {
		return false
	}
	return s.cache.shardFor(key).touchIf(key, s.ttl, pred)
}
