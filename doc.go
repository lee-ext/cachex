// Package cachex provides a lightweight, zero-dependency, generic in-memory
// TTL cache and keyed delayed-task wheel for Go 1.27+.
//
// Each Cache partitions keys across power-of-two shards using
// hash/maphash.Comparable, protected by per-shard sync.RWMutex for high-throughput
// concurrent reads. A single background goroutine drives each shard's fixed 1s
// time wheel, adaptive sub-second near queue (<= 5ms expiration precision), and
// overflow lazily-sorted slice (pre-sorted during idle ticks).
package cachex
