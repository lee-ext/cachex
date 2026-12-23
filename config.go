package cachex

import "time"

const (
	// NoTTL indicates that a cache entry never expires.
	// Passing 0 or any other non-positive TTL to SetWithTTL/SetNXWithTTL/TouchWithTTL
	// treats the entry as immediately expired (not stored / deleted).
	NoTTL time.Duration = -1

	defaultShards       = 32
	maxShards           = 1024
	defaultTickInterval = time.Second
	defaultWheelSize    = 3600
)

type config struct {
	shards        int
	tickInterval  time.Duration
	wheelSize     int
	maxEntries    int
	defaultTTL    time.Duration
	hasDefaultTTL bool
}

// Option configures a Cache.
type Option func(*config)

func defaultConfig() config {
	return config{
		shards:       defaultShards,
		tickInterval: defaultTickInterval,
		wheelSize:    defaultWheelSize,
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
	if cfg.tickInterval <= 0 {
		cfg.tickInterval = defaultTickInterval
	} else if cfg.tickInterval < time.Millisecond {
		cfg.tickInterval = time.Millisecond
	}
	if cfg.wheelSize <= 0 {
		cfg.wheelSize = defaultWheelSize
	}
	if cfg.maxEntries < 0 {
		cfg.maxEntries = 0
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

// WithTickInterval sets the time wheel tick granularity (minimum 1ms). Default is 1s.
func WithTickInterval(d time.Duration) Option {
	return func(c *config) {
		c.tickInterval = d
	}
}

// WithWheelSize sets the number of slots in each shard's single-layer time wheel.
// Entries with TTL beyond wheelSize * tickInterval are stored in the overflow
// lazily-sorted slice. Default is 3600 (1 hour at 1s tick).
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
// Passing 0 or any other non-positive duration panics in New.
// If WithDefaultTTL is not configured, calling Set, SetNX, or Touch panics.
func WithDefaultTTL(d time.Duration) Option {
	return func(c *config) {
		c.defaultTTL = d
		c.hasDefaultTTL = true
	}
}
