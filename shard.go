package cachex

import (
	"math"
	"sync"
	"time"
)

const (
	evictSampleSize = 5
	// inWheelFlag is stored in the top bit of entry.version when the entry's
	// expiration is scheduled directly in a time-wheel slot (not in overflow).
	inWheelFlag uint64 = 1 << 63
)

type entry[V any] struct {
	value    V
	expireAt int64 // monotonic nanosecond offset from Cache.epoch; 0 means no expiration
	version  uint64
}

type kv[K comparable, V any] struct {
	key   K
	value V
}

type shard[K comparable, V any] struct {
	mu         sync.RWMutex
	epoch      time.Time
	maxEntries int
	items      map[K]entry[V]
	wheel      timeWheel[K]
	version    uint64
	_          [64]byte // prevent false sharing between adjacent shards
}

func (s *shard[K, V]) init(epoch time.Time, cfg config, maxEntries int) {
	s.epoch = epoch
	s.maxEntries = maxEntries
	s.items = make(map[K]entry[V])
	s.wheel = newTimeWheel[K](cfg.wheelSize, int64(cfg.tickInterval), nowMono(epoch))
}

func nowMono(epoch time.Time) int64 {
	// Add 1 so every valid monotonic timestamp is >= 1, reserving 0 for "no expiration".
	return int64(time.Since(epoch)) + 1
}

func isExpiredTTL(ttl time.Duration) bool {
	return ttl != NoTTL && ttl <= 0
}

func addTTL(now int64, ttl time.Duration) int64 {
	if ttl == NoTTL {
		return 0
	}
	d := int64(ttl)
	if now > math.MaxInt64-d {
		return math.MaxInt64
	}
	return now + d
}

func (s *shard[K, V]) set(key K, value V, ttl time.Duration) {
	if isExpiredTTL(ttl) {
		s.delete(key)
		return
	}
	now := nowMono(s.epoch)
	s.mu.Lock()
	existing, exists := s.items[key]
	if !exists && s.maxEntries > 0 && len(s.items) >= s.maxEntries {
		s.evictOneLocked(now)
	}
	s.putLocked(key, value, ttl, now, existing, exists)
	s.mu.Unlock()
}

func (s *shard[K, V]) setNX(key K, value V, ttl time.Duration) bool {
	if isExpiredTTL(ttl) {
		return false
	}
	now := nowMono(s.epoch)
	s.mu.Lock()
	existing, exists := s.items[key]
	if exists && (existing.expireAt == 0 || now < existing.expireAt) {
		s.mu.Unlock()
		return false
	}
	if !exists && s.maxEntries > 0 && len(s.items) >= s.maxEntries {
		s.evictOneLocked(now)
	}
	s.putLocked(key, value, ttl, now, existing, exists)
	s.mu.Unlock()
	return true
}

func (s *shard[K, V]) touch(key K, ttl time.Duration) bool {
	now := nowMono(s.epoch)
	s.mu.Lock()
	existing, exists := s.items[key]
	if !exists {
		s.mu.Unlock()
		return false
	}
	if existing.expireAt > 0 && now >= existing.expireAt {
		delete(s.items, key)
		s.mu.Unlock()
		return false
	}
	if isExpiredTTL(ttl) {
		delete(s.items, key)
		s.maybeCompactOverflowLocked()
		s.mu.Unlock()
		return true
	}
	s.putLocked(key, existing.value, ttl, now, existing, true)
	s.mu.Unlock()
	return true
}

func (s *shard[K, V]) putLocked(key K, value V, ttl time.Duration, now int64, existing entry[V], exists bool) {
	expireAt := addTTL(now, ttl)
	if exists && expireAt > 0 && existing.expireAt > 0 && (existing.version&inWheelFlag) != 0 {
		oldTick, oldInWheel := s.wheel.scheduledTick(existing.expireAt)
		newTick, newInWheel := s.wheel.scheduledTick(expireAt)
		if oldInWheel && newInWheel && oldTick == newTick && oldTick > s.wheel.currentTick {
			// Reuse the existing version and wheel slot entry to avoid zombie buildup
			// during high-frequency overwrites or heartbeat touches within the same tick.
			s.items[key] = entry[V]{
				value:    value,
				expireAt: expireAt,
				version:  existing.version,
			}
			return
		}
	}

	s.version++
	version := s.version
	if expireAt > 0 {
		_, inWheel := s.wheel.scheduledTick(expireAt)
		if inWheel {
			version |= inWheelFlag
		}
		s.wheel.add(key, version, expireAt)
		s.maybeCompactOverflowLocked()
	}
	s.items[key] = entry[V]{
		value:    value,
		expireAt: expireAt,
		version:  version,
	}
}

func (s *shard[K, V]) get(key K) (V, time.Duration, bool) {
	var zero V
	s.mu.RLock()
	e, ok := s.items[key]
	s.mu.RUnlock()
	if !ok {
		return zero, 0, false
	}
	if e.expireAt > 0 {
		now := nowMono(s.epoch)
		if now >= e.expireAt {
			// Lazy expiration without upgrading to a write lock;
			// the time wheel (or next write) removes the stale entry.
			return zero, 0, false
		}
		return e.value, time.Duration(e.expireAt - now), true
	}
	return e.value, NoTTL, true
}

func (s *shard[K, V]) delete(key K) {
	s.mu.Lock()
	delete(s.items, key)
	s.maybeCompactOverflowLocked()
	s.mu.Unlock()
}

func (s *shard[K, V]) clear() {
	now := nowMono(s.epoch)
	s.mu.Lock()
	clear(s.items)
	s.wheel.reset(now)
	s.mu.Unlock()
}

func (s *shard[K, V]) len() int {
	s.mu.RLock()
	n := len(s.items)
	s.mu.RUnlock()
	return n
}

func (s *shard[K, V]) snapshot() []kv[K, V] {
	now := nowMono(s.epoch)
	s.mu.RLock()
	out := make([]kv[K, V], 0, len(s.items))
	for k, e := range s.items {
		if e.expireAt > 0 && now >= e.expireAt {
			continue
		}
		out = append(out, kv[K, V]{key: k, value: e.value})
	}
	s.mu.RUnlock()
	return out
}

func (s *shard[K, V]) onTick(now int64) {
	s.mu.Lock()
	s.wheel.advance(now, func(key K, version uint64) {
		cur, ok := s.items[key]
		if !ok || cur.version != version {
			return
		}
		if cur.expireAt > 0 && now >= cur.expireAt {
			delete(s.items, key)
		}
	})
	s.mu.Unlock()
}

func (s *shard[K, V]) maybeCompactOverflowLocked() {
	if len(s.wheel.overflow) > overflowCompactMinLen && len(s.wheel.overflow) > 2*len(s.items) {
		s.wheel.compactOverflow(func(key K, version uint64) bool {
			cur, ok := s.items[key]
			return ok && cur.version == version
		})
	}
}

func (s *shard[K, V]) evictOneLocked(now int64) {
	var victimKey K
	var victim entry[V]
	var hasVictim bool
	sampled := 0
	for k, e := range s.items {
		if e.expireAt > 0 && now >= e.expireAt {
			delete(s.items, k)
			return
		}
		if !hasVictim || isBetterVictim(e, victim) {
			victimKey = k
			victim = e
			hasVictim = true
		}
		sampled++
		if sampled >= evictSampleSize {
			break
		}
	}
	if hasVictim {
		delete(s.items, victimKey)
	}
}

func isBetterVictim[V any](cand, cur entry[V]) bool {
	switch {
	case cand.expireAt > 0 && cur.expireAt == 0:
		return true
	case cand.expireAt == 0 && cur.expireAt > 0:
		return false
	case cand.expireAt > 0 && cur.expireAt > 0:
		if cand.expireAt != cur.expireAt {
			return cand.expireAt < cur.expireAt
		}
		return (cand.version &^ inWheelFlag) < (cur.version &^ inWheelFlag)
	default:
		return (cand.version &^ inWheelFlag) < (cur.version &^ inWheelFlag)
	}
}
