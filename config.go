package cachex

import "time"

const (
	// NoTTL indicates that a cache entry never expires.
	// Passing 0 or any other non-positive TTL via Cache.WithTTL treats the entry
	// as immediately expired (Set/Touch/TouchIf delete any matching existing
	// entry; SetIf returns false without storing or deleting).
	NoTTL time.Duration = -1

	defaultShards        = 32
	maxShards            = 1024
	defaultWheelSize     = 3600 // 3600 x 1s = 1 hour near-term wheel window
	fixedTickMs          = 1000 // fixed 1s time-wheel tick interval (m = 1000ms)
	fixedTick            = time.Second
	subTickMs            = 5                         // 5ms sub-wheel granularity (<= 5ms precision)
	subWheelSlots        = fixedTickMs/subTickMs + 1 // 201 slots covering offsets [0..1000ms]
	evictWorkerChunkSize = 128                       // max items per batch sent to an eviction worker
)

type config struct {
	shards        int
	shardsSet     bool
	wheelSize     int
	maxEntries    int
	defaultTTL    time.Duration
	hasDefaultTTL bool
	evictWorkers  int
}

func defaultConfig() config {
	return config{
		shards:    defaultShards,
		wheelSize: defaultWheelSize,
	}
}

func (c config) normalize() config {
	if !c.shardsSet {
		c.shards = defaultShards
	} else {
		c.shards = normalizeShards(c.shards)
	}
	if c.wheelSize <= 0 {
		c.wheelSize = defaultWheelSize
	}
	if c.maxEntries < 0 {
		c.maxEntries = 0
	}
	if c.evictWorkers < 0 {
		c.evictWorkers = 0
	}
	if c.hasDefaultTTL && c.defaultTTL != NoTTL && c.defaultTTL <= 0 {
		panic("cachex: invalid default TTL; must be > 0 or NoTTL")
	}
	return c
}

func normalizeShards(n int) int {
	if n <= 1 {
		return 1
	}
	if n >= maxShards {
		return maxShards
	}
	// Round up to the next power of two.
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// Builder configures and constructs a Cache[K, V].
// Each setter returns an updated copy so builders can be reused safely.
type Builder[K comparable, V any] struct {
	cfg     config
	onEvict func(K, V, EvictReason)
}

// NewBuilder creates a Builder with default settings:
//   - Shards: 32
//   - WheelSize: 3600 (1 hour at fixed 1s tick, paired with a 5ms bitset sub-wheel)
//   - MaxEntries: 0 (unbounded)
//   - DefaultTTL: unset
//   - OnEvict: nil
//   - EvictWorkers: 0 (synchronous lock-free eviction callbacks)
func NewBuilder[K comparable, V any]() Builder[K, V] {
	return Builder[K, V]{cfg: defaultConfig()}
}

// Shards sets the number of cache shards.
// Values are rounded up to a power of two and clamped to [1, 1024]. Default is 32.
func (b Builder[K, V]) Shards(n int) Builder[K, V] {
	b.cfg.shards = n
	b.cfg.shardsSet = true
	return b
}

// WheelSize sets the number of 1-second slots in each shard's time wheel.
// Entries expiring beyond slots seconds are stored in the overflow lazily-sorted
// slice (pre-sorted off-lock during idle ticks). Default is 3600 (1 hour).
func (b Builder[K, V]) WheelSize(slots int) Builder[K, V] {
	b.cfg.wheelSize = slots
	return b
}

// MaxEntries sets an approximate maximum number of entries across the cache.
// Each shard gets ceil(n / shards) entries. When a shard is full, new inserts
// sample up to 5 entries (expired first, then earliest-expiring, then oldest
// version). Zero or negative disables the limit (default).
func (b Builder[K, V]) MaxEntries(n int) Builder[K, V] {
	b.cfg.maxEntries = n
	return b
}

// DefaultTTL sets the default TTL used by Set, SetIf, Touch, and TouchIf when
// called directly on Cache rather than through Cache.WithTTL.
// Pass a positive duration or NoTTL (-1). Passing 0 or any other non-positive
// duration panics in Build. If DefaultTTL is not configured, calling Set,
// SetIf, Touch, or TouchIf directly on Cache panics.
func (b Builder[K, V]) DefaultTTL(d time.Duration) Builder[K, V] {
	b.cfg.defaultTTL = d
	b.cfg.hasDefaultTTL = true
	return b
}

// OnEvict registers a callback invoked with (key, value, reason) outside shard
// locks (safe to re-enter Cache, except never call Cache.Close on the same
// cache from inside OnEvict) at most once per stored entry on expiration,
// capacity eviction, deletion, replacement, or Close.
//
// Use Cache.Take to atomically remove and reclaim ownership of a live entry
// without triggering OnEvict. Plain caches without OnEvict skip all eviction
// tracking and incur zero callback overhead.
//
// Timer callbacks run on the background expiration goroutine or the optional
// EvictWorkers pool and isolate panics per entry so one failing callback cannot
// halt expiration or Close; panics from ordinary mutations (Set, SetIf, Touch,
// TouchIf, GetMutWith, Delete, Clear, Take) propagate to the caller.
//
// WARNING: Keep callbacks short—do NOT perform synchronous slow or blocking
// operations (network I/O, RPC calls, database writes, disk flushes) inside fn,
// as they will stall callers or delay the expiration scheduler. Spawn a
// separate goroutine / push to an async queue for slow work, or configure
// EvictWorkers for burst expirations.
func (b Builder[K, V]) OnEvict(fn func(key K, value V, reason EvictReason)) Builder[K, V] {
	b.onEvict = fn
	return b
}

// EvictWorkers configures a bounded pool of n background worker goroutines to
// execute expiration OnEvict callbacks concurrently in batches (ignored if
// OnEvict is nil). Default is 0, which runs OnEvict synchronously outside shard
// locks on the expiration goroutine.
//
// A full worker queue backpressures the expiration goroutine until a worker
// accepts another batch, and callbacks may complete out of order.
func (b Builder[K, V]) EvictWorkers(n int) Builder[K, V] {
	b.cfg.evictWorkers = n
	return b
}

// Build creates and starts the Cache with its single adaptive background
// expiration goroutine (and optional eviction worker pool).
func (b Builder[K, V]) Build() *Cache[K, V] {
	return newCache[K, V](b.cfg, b.onEvict)
}
