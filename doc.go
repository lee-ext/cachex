// Package cachex provides a lightweight, zero-dependency, generic in-memory
// TTL cache and keyed delayed-task wheel for Go 1.27+.
//
// Each Cache partitions keys across power-of-two shards using
// hash/maphash.Comparable, protected by per-shard sync.RWMutex with 128-byte
// cache-line padding for scalable concurrent reads. A single adaptive
// background goroutine drives each shard's 201 x 5ms bitset sub-wheel (<= 5ms
// precision, zero sorting), fixed 1s wheel, and off-lock pre-sorted overflow
// slice.
//
// Configure Builder.OnEvict to receive (key, value, reason) notifications
// outside shard locks (with an optional bounded batch worker pool via
// Builder.EvictWorkers). Plain caches without OnEvict skip all eviction
// tracking and incur zero callback overhead.
package cachex
