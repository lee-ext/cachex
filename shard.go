package cachex

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

const (
	evictSampleSize = 5
	// inWheelFlag is stored in the top bit of entry.version when the entry's
	// expiration is scheduled directly in a time-wheel slot (not in near or overflow).
	inWheelFlag uint64 = 1 << 63
)

type entry[V any] struct {
	value    V
	expireAt int64 // monotonic millisecond offset from Cache.epoch; 0 means no expiration
	version  uint64
}

type kv[K comparable, V any] struct {
	key   K
	value V
}

type shard[K comparable, V any] struct {
	mu          sync.RWMutex
	epoch       time.Time
	maxEntries  int
	onEvict     func(V, EvictReason)
	closed      bool
	items       map[K]entry[V]
	wheel       timeWheel[K]
	version     uint64
	nextEarlyMs atomic.Int64 // earliest live expireAt in wheel.near; 0 if none
	_           [64]byte     // prevent false sharing between adjacent shards
}

func (s *shard[K, V]) init(epoch time.Time, cfg config, maxEntries int, onEvict func(V, EvictReason)) {
	s.epoch = epoch
	s.maxEntries = maxEntries
	s.onEvict = onEvict
	s.items = make(map[K]entry[V])
	s.wheel = newTimeWheel[K](cfg.wheelSize, fixedTickMs, nowMs(epoch))
}

func nowMs(epoch time.Time) int64 {
	return time.Since(epoch).Milliseconds()
}

func durationToMs(d time.Duration) int64 {
	ms := int64(d) / int64(time.Millisecond)
	if int64(d)%int64(time.Millisecond) != 0 {
		ms++
	}
	return ms
}

func isExpiredTTL(ttl time.Duration) bool {
	return ttl != NoTTL && ttl <= 0
}

func addTTL(now int64, ttl time.Duration) int64 {
	if ttl == NoTTL {
		return 0
	}
	d := durationToMs(ttl)
	if now > math.MaxInt64-d {
		return math.MaxInt64
	}
	return now + d
}

// set stores (key, value, ttl) and returns an early expireAt (> 0) if the entry
// was placed in the sub-tick near slice and may require an early timer wakeup.
func (s *shard[K, V]) set(key K, value V, ttl time.Duration) int64 {
	if isExpiredTTL(ttl) {
		s.delete(key)
		return 0
	}
	now := nowMs(s.epoch)
	var evictValue V
	var evictReason EvictReason
	var evicted bool

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0
	}
	existing, exists := s.items[key]
	if exists {
		if s.onEvict != nil {
			evictValue = existing.value
			if existing.expireAt > 0 && now >= existing.expireAt {
				evictReason = EvictExpired
			} else {
				evictReason = EvictReplaced
			}
			evicted = true
		}
	} else if s.maxEntries > 0 && len(s.items) >= s.maxEntries {
		evictValue, evictReason, evicted = s.evictOneLocked(now)
	}
	earlyMs := s.putLocked(key, value, ttl, now, existing, exists)
	s.mu.Unlock()

	if evicted && s.onEvict != nil {
		s.onEvict(evictValue, evictReason)
	}
	return earlyMs
}

func (s *shard[K, V]) setNX(key K, value V, ttl time.Duration) (stored bool, earlyMs int64) {
	if isExpiredTTL(ttl) {
		return false, 0
	}
	now := nowMs(s.epoch)
	var evictValue V
	var evictReason EvictReason
	var evicted bool

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false, 0
	}
	existing, exists := s.items[key]
	if exists && (existing.expireAt == 0 || now < existing.expireAt) {
		s.mu.Unlock()
		return false, 0
	}
	if exists {
		if s.onEvict != nil {
			evictValue = existing.value
			evictReason = EvictExpired
			evicted = true
		}
	} else if s.maxEntries > 0 && len(s.items) >= s.maxEntries {
		evictValue, evictReason, evicted = s.evictOneLocked(now)
	}
	earlyMs = s.putLocked(key, value, ttl, now, existing, exists)
	s.mu.Unlock()

	if evicted && s.onEvict != nil {
		s.onEvict(evictValue, evictReason)
	}
	return true, earlyMs
}

func (s *shard[K, V]) touch(key K, ttl time.Duration) (ok bool, earlyMs int64) {
	now := nowMs(s.epoch)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false, 0
	}
	existing, exists := s.items[key]
	if !exists {
		s.mu.Unlock()
		return false, 0
	}
	if existing.expireAt > 0 && now >= existing.expireAt {
		delete(s.items, key)
		s.mu.Unlock()
		if s.onEvict != nil {
			s.onEvict(existing.value, EvictExpired)
		}
		return false, 0
	}
	if isExpiredTTL(ttl) {
		delete(s.items, key)
		s.maybeCompactSlicesLocked()
		s.mu.Unlock()
		if s.onEvict != nil {
			s.onEvict(existing.value, EvictDeleted)
		}
		return true, 0
	}
	earlyMs = s.putLocked(key, existing.value, ttl, now, existing, true)
	s.mu.Unlock()
	return true, earlyMs
}

func (s *shard[K, V]) putLocked(key K, value V, ttl time.Duration, now int64, existing entry[V], exists bool) int64 {
	expireAt := addTTL(now, ttl)
	if exists && expireAt > 0 && existing.expireAt > 0 && (existing.version&inWheelFlag) != 0 {
		oldBucket, oldTier := s.wheel.classify(existing.expireAt)
		newBucket, newTier := s.wheel.classify(expireAt)
		if oldTier == tierWheel && newTier == tierWheel && oldBucket == newBucket && oldBucket > s.wheel.currentTick {
			// Reuse the existing version and wheel slot entry to avoid zombie buildup
			// during high-frequency overwrites or heartbeat touches within the same 1s bucket.
			// When the slot drains, it reads the fresh expireAt from s.items[key].
			s.items[key] = entry[V]{
				value:    value,
				expireAt: expireAt,
				version:  existing.version,
			}
			return 0
		}
	}

	s.version++
	version := s.version
	var earlyMs int64
	if expireAt > 0 {
		_, tier := s.wheel.classify(expireAt)
		if tier == tierWheel {
			version |= inWheelFlag
		}
		s.wheel.add(key, version, expireAt)
		if tier == tierNear {
			if cur := s.nextEarlyMs.Load(); cur == 0 || expireAt < cur {
				s.nextEarlyMs.Store(expireAt)
			}
			earlyMs = expireAt
		}
		s.maybeCompactSlicesLocked()
	}
	s.items[key] = entry[V]{
		value:    value,
		expireAt: expireAt,
		version:  version,
	}
	return earlyMs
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
		now := nowMs(s.epoch)
		if now >= e.expireAt {
			// Lazy expiration without upgrading to a write lock;
			// the time wheel / early tick removes the stale entry.
			return zero, 0, false
		}
		return e.value, time.Duration(e.expireAt-now) * time.Millisecond, true
	}
	return e.value, NoTTL, true
}

func (s *shard[K, V]) take(key K) (V, bool) {
	var zero V
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return zero, false
	}
	existing, exists := s.items[key]
	if !exists {
		s.mu.Unlock()
		return zero, false
	}
	delete(s.items, key)
	s.maybeCompactSlicesLocked()
	s.mu.Unlock()

	if existing.expireAt > 0 && nowMs(s.epoch) >= existing.expireAt {
		if s.onEvict != nil {
			s.onEvict(existing.value, EvictExpired)
		}
		return zero, false
	}
	return existing.value, true
}

func (s *shard[K, V]) delete(key K) {
	if s.onEvict == nil {
		s.mu.Lock()
		if !s.closed {
			delete(s.items, key)
			s.maybeCompactSlicesLocked()
		}
		s.mu.Unlock()
		return
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	existing, exists := s.items[key]
	if !exists {
		s.mu.Unlock()
		return
	}
	delete(s.items, key)
	s.maybeCompactSlicesLocked()
	s.mu.Unlock()

	reason := EvictDeleted
	if existing.expireAt > 0 && nowMs(s.epoch) >= existing.expireAt {
		reason = EvictExpired
	}
	s.onEvict(existing.value, reason)
}

func (s *shard[K, V]) clear(reason EvictReason) {
	s.clearAndClose(reason, false)
}

func (s *shard[K, V]) close() {
	s.clearAndClose(EvictClosed, true)
}

func (s *shard[K, V]) clearAndClose(reason EvictReason, markClosed bool) {
	now := nowMs(s.epoch)
	var evicted []evictedEntry[V]

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if markClosed {
		s.closed = true
	}
	if s.onEvict != nil && len(s.items) > 0 {
		evicted = make([]evictedEntry[V], 0, len(s.items))
		for _, e := range s.items {
			r := reason
			if e.expireAt > 0 && now >= e.expireAt {
				r = EvictExpired
			}
			evicted = append(evicted, evictedEntry[V]{value: e.value, reason: r})
		}
	}
	clear(s.items)
	s.wheel.reset(now)
	s.nextEarlyMs.Store(0)
	s.mu.Unlock()

	for _, item := range evicted {
		s.onEvict(item.value, item.reason)
	}
}

func (s *shard[K, V]) len() int {
	s.mu.RLock()
	n := len(s.items)
	s.mu.RUnlock()
	return n
}

func (s *shard[K, V]) snapshot() []kv[K, V] {
	now := nowMs(s.epoch)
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

func (s *shard[K, V]) isLiveLocked(key K, version uint64) bool {
	cur, ok := s.items[key]
	return ok && cur.version == version
}

// onWheelTick advances the 1s wheel, expires due near entries, refreshes
// nextEarlyMs, and pre-sorts overflow during idle ticks when no expiration ran.
func (s *shard[K, V]) onWheelTick(now int64, buf []evictedEntry[V]) []evictedEntry[V] {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return buf
	}

	expireItem := func(key K, version uint64) {
		cur, ok := s.items[key]
		if !ok || cur.version != version {
			return
		}
		if cur.expireAt > 0 && now >= cur.expireAt {
			delete(s.items, key)
			if s.onEvict != nil {
				buf = append(buf, evictedEntry[V]{value: cur.value, reason: EvictExpired})
			}
		}
	}

	onSlotItem := func(key K, version uint64) (int64, bool) {
		cur, ok := s.items[key]
		if !ok || cur.version != version || cur.expireAt <= 0 {
			return 0, false
		}
		if now >= cur.expireAt {
			delete(s.items, key)
			if s.onEvict != nil {
				buf = append(buf, evictedEntry[V]{value: cur.value, reason: EvictExpired})
			}
			return 0, false
		}
		return cur.expireAt, true
	}

	didWheelWork := s.wheel.advance(now, onSlotItem, expireItem)
	didNearWork := s.wheel.expireNear(now, expireItem)
	if !didWheelWork && !didNearWork {
		s.wheel.maybePreSortOverflow()
	}
	s.nextEarlyMs.Store(s.wheel.nextNearExpire(s.isLiveLocked))
	s.mu.Unlock()

	return s.flushEvicted(buf)
}

// onEarlyTick expires due entries in the sub-tick near slice and updates nextEarlyMs.
func (s *shard[K, V]) onEarlyTick(now int64, buf []evictedEntry[V]) []evictedEntry[V] {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return buf
	}
	s.wheel.expireNear(now, func(key K, version uint64) {
		cur, ok := s.items[key]
		if !ok || cur.version != version {
			return
		}
		if cur.expireAt > 0 && now >= cur.expireAt {
			delete(s.items, key)
			if s.onEvict != nil {
				buf = append(buf, evictedEntry[V]{value: cur.value, reason: EvictExpired})
			}
		}
	})
	s.nextEarlyMs.Store(s.wheel.nextNearExpire(s.isLiveLocked))
	s.mu.Unlock()

	return s.flushEvicted(buf)
}

func (s *shard[K, V]) flushEvicted(buf []evictedEntry[V]) []evictedEntry[V] {
	if len(buf) == 0 {
		return buf
	}
	for _, item := range buf {
		s.onEvict(item.value, item.reason)
	}
	clear(buf)
	if cap(buf) > slotShrinkCapThreshold {
		return nil
	}
	return buf[:0]
}

func (s *shard[K, V]) maybeCompactSlicesLocked() {
	if len(s.wheel.near) > sliceCompactMinLen && len(s.wheel.near) > 2*len(s.items) {
		s.wheel.compactNear(s.isLiveLocked)
	}
	if len(s.wheel.overflow) > sliceCompactMinLen && len(s.wheel.overflow) > 2*len(s.items) {
		s.wheel.compactOverflow(s.isLiveLocked)
	}
}

func (s *shard[K, V]) evictOneLocked(now int64) (V, EvictReason, bool) {
	var zero V
	var victimKey K
	var victim entry[V]
	var hasVictim bool
	sampled := 0
	for k, e := range s.items {
		if e.expireAt > 0 && now >= e.expireAt {
			delete(s.items, k)
			return e.value, EvictExpired, true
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
		return victim.value, EvictCapacity, true
	}
	return zero, 0, false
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
