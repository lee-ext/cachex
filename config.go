package cachex

import "time"

const (
	// NoTTL indicates that a cache entry never expires.
	// Passing 0 or any other non-positive TTL to SetWithTTL/SetNXWithTTL/TouchWithTTL
	// treats the entry as immediately expired (not stored / deleted).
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
	wheelSize     int
	maxEntries    int
	defaultTTL    time.Duration
	hasDefaultTTL bool
	evictWorkers  int
}

// Option configures a Cache or EvictCache.
type Option func(*config)

func defaultConfig() config {
	return config{
		shards:    defaultShards,
		wheelSize: defaultWheelSize,
	}
}

func buildConfig(options []Option) config {
	cfg := defaultConfig()
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	cfg.shards = normalizeShards(cfg.shards)
	if cfg.wheelSize <= 0 {
		cfg.wheelSize = defaultWheelSize
	}
	if cfg.maxEntries < 0 {
		cfg.maxEntries = 0
	}
	if cfg.evictWorkers < 0 {
		cfg.evictWorkers = 0
	}
	if cfg.hasDefaultTTL && cfg.defaultTTL != NoTTL && cfg.defaultTTL <= 0 {
		panic("cachex: invalid default TTL; must be > 0 or NoTTL")
	}
	return cfg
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

// WithShards sets the number of cache shards.
// Values are rounded up to a power of two (clamped to [1, 1024]). Default is 32.
func WithShards(n int) Option {
	return func(c *config) {
		c.shards = n
	}
}

// WithWheelSize sets the number of 1-second slots in each shard's time wheel.
// Entries expiring beyond wheelSize seconds are stored in the overflow
// lazily-sorted slice. Default is 3600 (1 hour).
func WithWheelSize(slots int) Option {
	return func(c *config) {
		c.wheelSize = slots
	}
}

// WithMaxEntries sets an approximate maximum number of entries across the cache.
// When a shard reaches its quota, new inserts evict one entry using 5-key random
// sampling (expired entries first, then earliest-expiring, then oldest).
// Zero or negative disables the limit (default).
func WithMaxEntries(n int) Option {
	return func(c *config) {
		c.maxEntries = n
	}
}

// WithDefaultTTL sets the default TTL used by Set, SetNX, and Touch when no
// explicit TTL is provided. Pass a positive duration or NoTTL (-1).
// Passing 0 or any other non-positive duration panics in New/NewEvict.
// If WithDefaultTTL is not configured, calling Set, SetNX, or Touch panics.
func WithDefaultTTL(d time.Duration) Option {
	return func(c *config) {
		c.defaultTTL = d
		c.hasDefaultTTL = true
	}
}

// WithEvictWorkers configures a bounded pool of n background worker goroutines
// to execute EvictCache expiration callbacks concurrently in batches (ignored
// by plain Cache). Default is 0, which executes OnEvict synchronously outside
// shard locks on the expiration goroutine.
//
// Enable this option (e.g. WithEvictWorkers(runtime.GOMAXPROCS(0))) when large
// batches of entries may expire simultaneously so callbacks do not stall the
// <= 5ms expiration scheduler.
func WithEvictWorkers(n int) Option {
	return func(c *config) {
		c.evictWorkers = n
	}
}
