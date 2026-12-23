// Package cachex provides a lightweight, zero-dependency, generic in-memory
// TTL cache for Go 1.27+.
//
// Each Cache partitions keys across power-of-two shards using
// hash/maphash.Comparable, protected by per-shard sync.RWMutex for lock-free
// concurrent reads and minimal contention. A single background goroutine drives
// each shard's single-layer time wheel and overflow lazily-sorted slice.
package cachex
