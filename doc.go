// Package cachex provides a lightweight, zero-dependency, generic in-memory
// TTL cache and keyed delayed-task wheel for Go 1.27+.
//
// Each Cache partitions keys across power-of-two shards using
// hash/maphash.Comparable, protected by per-shard sync.RWMutex with 128-byte
// cache-line isolation for scalable concurrent reads. A single adaptive
// background goroutine drives each shard's lazily allocated 3-tier time wheel
// (201 x 5ms bitset sub-wheel, fixed 1s wheel with immediate post-drain slot
// release, and off-lock pre-sorted overflow slice with an in-lock revolution
// fallback), skipping write locks on NoTTL-only shards with zero sorting on the
// sub-wheel and 1s wheel hot paths. Actual callback latency depends on OS
// scheduling, lock contention, and callback load.
//
// Configure Builder.OnEvict to receive (key, value, reason) notifications
// outside shard locks (with per-entry panic isolation for background timer and
// Close callbacks, and an optional bounded batch worker pool via
// Builder.EvictWorkers). Plain caches without OnEvict skip all eviction
// tracking and incur zero callback overhead.
package cachex
