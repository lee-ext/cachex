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
		panic("cachex: default TTL not configured; use Builder.DefaultTTL or *WithTTL")
	}
}

// Set stores key with value using the cache's default TTL.
// It panics if Builder.DefaultTTL was not configured.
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
	c.shardFor(key).set(key, value, ttl, false)
}

// SetNX stores key with value using the cache's default TTL only if key is not
// currently present (or has already expired). It reports whether the value was stored.
// It panics if Builder.DefaultTTL was not configured.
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
	return c.shardFor(key).set(key, value, ttl, true)
}

// Touch renews the expiration of an existing live key using the cache's default TTL
// without replacing its value. It reports whether the key existed.
// It panics if Builder.DefaultTTL was not configured.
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
	return c.shardFor(key).touch(key, ttl)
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
