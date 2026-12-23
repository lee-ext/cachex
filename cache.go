package cachex

import (
	"hash/maphash"
	"iter"
	"sync"
	"sync/atomic"
	"time"
)

// Cache is a concurrent, sharded in-memory TTL cache backed by per-shard
// sync.RWMutex, a fixed 1-second time wheel with <= 5ms adaptive sub-tick
// early wakeups, and an overflow lazily-sorted slice.
// Cache accepts any value type V without invoking eviction callbacks.
// For values that implement Evictable and need cleanup callbacks, use EvictCache.
//
// Always call Close when done to stop the background expiration goroutine.
type Cache[K comparable, V any] struct {
	seed          maphash.Seed
	shards        []shard[K, V]
	mask          uint64
	epoch         time.Time
	defaultTTL    time.Duration
	hasDefaultTTL bool

	nextWakeupMs atomic.Int64
	wakeCh       chan struct{}

	closed    atomic.Bool
	closeOnce sync.Once
	stopCh    chan struct{}
	wg        sync.WaitGroup
}

// EvictCache is a Cache whose values implement Evictable.
// V.OnEvict is invoked outside shard locks (exactly once per entry) on
// expiration, capacity eviction, deletion, replacement, or Close.
// Use Take to remove an entry and transfer ownership without invoking OnEvict.
type EvictCache[K comparable, V Evictable] struct {
	*Cache[K, V]
}

// New creates and starts a new Cache for any value type V.
func New[K comparable, V any](options ...Option) *Cache[K, V] {
	return newCache[K, V](nil, options)
}

// NewEvict creates and starts a new EvictCache whose values implement Evictable.
func NewEvict[K comparable, V Evictable](options ...Option) *EvictCache[K, V] {
	return &EvictCache[K, V]{
		Cache: newCache[K, V](func(value V, reason EvictReason) {
			value.OnEvict(reason)
		}, options),
	}
}

func newCache[K comparable, V any](onEvict func(V, EvictReason), options []Option) *Cache[K, V] {
	cfg := buildConfig(options)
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
		wakeCh:        make(chan struct{}, 1),
		stopCh:        make(chan struct{}),
	}
	for i := range c.shards {
		c.shards[i].init(epoch, cfg, maxPerShard, onEvict)
	}

	c.wg.Go(c.tickLoop)
	return c
}

func (c *Cache[K, V]) notifyEarly(expireAt int64) {
	next := c.nextWakeupMs.Load()
	if next > 0 && expireAt >= next {
		return
	}
	select {
	case c.wakeCh <- struct{}{}:
	default:
	}
}

func (c *Cache[K, V]) tickLoop() {
	nextWheelMs := nowMs(c.epoch) + fixedTickMs
	lastEarlyRunMs := int64(-minEarlyWakeStepMs)
	timer := time.NewTimer(fixedTick)
	defer timer.Stop()

	var evictBuf []evictedEntry[V]
	for {
		now := nowMs(c.epoch)
		wheelDue := now >= nextWheelMs
		if wheelDue {
			steps := (now-nextWheelMs)/fixedTickMs + 1
			nextWheelMs += steps * fixedTickMs
		}

		earliest := nextWheelMs
		ranEarly := false
		for i := range c.shards {
			s := &c.shards[i]
			if wheelDue {
				evictBuf = s.onWheelTick(now, evictBuf)
			} else if ne := s.nextEarlyMs.Load(); ne > 0 && ne <= now {
				evictBuf = s.onEarlyTick(now, evictBuf)
				ranEarly = true
			}
			if ne := s.nextEarlyMs.Load(); ne > 0 && ne < earliest {
				earliest = ne
			}
		}
		if ranEarly {
			lastEarlyRunMs = now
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

		fireMs := earliest
		if fireMs < nextWheelMs {
			// Coalesce bursty sub-5ms wakeups without starving or delaying nextWheelMs.
			if minFire := lastEarlyRunMs + minEarlyWakeStepMs; fireMs < minFire {
				fireMs = min(minFire, nextWheelMs)
			}
		}

		delayMs := fireMs - nowMs(c.epoch)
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
		panic("cachex: default TTL not configured; use WithDefaultTTL or *WithTTL")
	}
}

// Set stores key with value using the cache's default TTL.
// It panics if WithDefaultTTL was not configured.
func (c *Cache[K, V]) Set(key K, value V) {
	c.requireDefaultTTL()
	c.SetWithTTL(key, value, c.defaultTTL)
}

// SetWithTTL stores key with value and an explicit ttl.
// Pass NoTTL (-1) for entries that never expire.
// Passing 0 or any other non-positive ttl treats the entry as immediately
// expired: it is not stored and any existing entry for key is deleted.
func (c *Cache[K, V]) SetWithTTL(key K, value V, ttl time.Duration) {
	if c.closed.Load() {
		return
	}
	if early := c.shardFor(key).set(key, value, ttl); early > 0 {
		c.notifyEarly(early)
	}
}

// SetNX stores key with value using the cache's default TTL only if key is not
// currently present (or has already expired). It reports whether the value was stored.
// It panics if WithDefaultTTL was not configured.
func (c *Cache[K, V]) SetNX(key K, value V) bool {
	c.requireDefaultTTL()
	return c.SetNXWithTTL(key, value, c.defaultTTL)
}

// SetNXWithTTL stores key with value and an explicit ttl only if key is not
// currently present (or has already expired). It reports whether the value was stored.
// Pass NoTTL (-1) for entries that never expire.
// Passing 0 or any other non-positive ttl treats the entry as immediately
// expired and does not store it (returns false).
func (c *Cache[K, V]) SetNXWithTTL(key K, value V, ttl time.Duration) bool {
	if c.closed.Load() {
		return false
	}
	stored, early := c.shardFor(key).setNX(key, value, ttl)
	if early > 0 {
		c.notifyEarly(early)
	}
	return stored
}

// Touch renews the expiration of an existing live key using the cache's default TTL
// without replacing its value. It reports whether the key existed.
// It panics if WithDefaultTTL was not configured.
func (c *Cache[K, V]) Touch(key K) bool {
	c.requireDefaultTTL()
	return c.TouchWithTTL(key, c.defaultTTL)
}

// TouchWithTTL updates the TTL of an existing live key without replacing its value.
// Pass NoTTL (-1) to remove expiration.
// Passing 0 or any other non-positive ttl expires (deletes) the key immediately.
// It reports whether the key existed.
func (c *Cache[K, V]) TouchWithTTL(key K, ttl time.Duration) bool {
	if c.closed.Load() {
		return false
	}
	ok, early := c.shardFor(key).touch(key, ttl)
	if early > 0 {
		c.notifyEarly(early)
	}
	return ok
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

// Has reports whether key is currently present and not expired.
func (c *Cache[K, V]) Has(key K) bool {
	_, ok := c.Get(key)
	return ok
}

// Take atomically removes and returns the live value for key without invoking
// Evictable.OnEvict, transferring ownership back to the caller.
// If key is absent or already expired, it returns (zero, false) and notifies
// OnEvict(EvictExpired) if a lazily expired Evictable entry was removed.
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
// time. Expired entries are removed proactively by the time wheel and lazily on read.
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

// Close stops the background expiration goroutine, clears all shards, and waits
// for cleanup to complete. For EvictCache, remaining entries are drained and
// notified with EvictClosed (or EvictExpired if already past their TTL).
// Calling Close more than once is safe and idempotent.
func (c *Cache[K, V]) Close() {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		close(c.stopCh)
		c.wg.Wait()
		for i := range c.shards {
			c.shards[i].close()
		}
	})
}
