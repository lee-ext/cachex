// Package cachex provides a lightweight, zero-dependency, generic in-memory
// TTL cache and keyed delayed-task wheel for Go 1.27+.
//
// Each Cache partitions keys across power-of-two shards using
// hash/maphash.Comparable, protected by per-shard sync.RWMutex for high-throughput
// concurrent reads. A single background goroutine drives each shard's 201 x 5ms
// bitset sub-wheel (<= 5ms precision, zero sorting), fixed 1s wheel, and
// off-lock pre-sorted overflow slice. EvictCache supports compile-time resource
// cleanup via Evictable/EvictFunc and optional bounded batch workers via
// WithEvictWorkers.
package cachex
