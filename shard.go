package cachex

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	evictSampleSize = 5
	// Top two bits of entry.version record whether the entry is currently
	// scheduled directly in a 1s wheel slot or a 5ms sub-wheel slot, allowing
	// same-bucket overwrites to reuse the version with zero zombie buildup.
	inWheelFlag      uint64 = 1 << 63
	inSubWheelFlag   uint64 = 1 << 62
	versionFlagsMask uint64 = inWheelFlag | inSubWheelFlag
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
	onEvict     func(K, V, EvictReason)
	notifyEarly func(int64)
	closed      bool
	items       map[K]entry[V]
	wheel       timeWheel[K]
	version     uint64
	hasTimed    atomic.Bool  // true once any TTL entry has been scheduled since init/reset
	nextEarlyMs atomic.Int64 // earliest 5ms sub-slot fire timestamp; 0 if none
	_           [128]byte    // prevent false sharing on both 64B (x86-64) and 128B (Apple Silicon) cache lines
}

func (s *shard[K, V]) init(epoch time.Time, cfg config, maxEntries int, onEvict func(K, V, EvictReason), notifyEarly func(int64)) {
	s.epoch = epoch
	s.maxEntries = maxEntries
	s.onEvict = onEvict
	s.notifyEarly = notifyEarly
	s.items = make(map[K]entry[V])
	s.wheel = newTimeWheel[K](cfg.wheelSize, fixedTickMs, 0)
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

// set unconditionally stores (key, value, ttl) (or deletes key on non-positive
// TTL other than NoTTL). If the entry tightened this shard's earliest 5ms
// sub-wheel wakeup, notifyEarly runs immediately after unlocking—before any
// old-value OnEvict callback—so a slow or panicking callback cannot delay or
// cancel the wakeup.
func (s *shard[K, V]) set(key K, value V, ttl time.Duration) {
	if isExpiredTTL(ttl) {
		s.delete(key)
		return
	}
	var evictKey K
	var evictValue V
	var evictReason EvictReason
	var evicted bool

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	// Read the monotonic clock inside the write lock so lock-wait time does not
	// eat into short TTLs, while still deferring clock reads on NoTTL writes
	// unless an expiry check or capacity eviction needs now.
	var now int64
	if ttl != NoTTL {
		now = nowMs(s.epoch)
	}
	existing, exists := s.items[key]
	if exists {
		if s.onEvict != nil {
			evictKey = key
			evictValue = existing.value
			evictReason = EvictReplaced
			if existing.expireAt > 0 {
				if ttl == NoTTL {
					now = nowMs(s.epoch)
				}
				if now >= existing.expireAt {
					evictReason = EvictExpired
				}
			}
			evicted = true
		}
	} else if s.maxEntries > 0 && len(s.items) >= s.maxEntries {
		if ttl == NoTTL {
			now = nowMs(s.epoch)
		}
		evictKey, evictValue, evictReason, evicted = s.evictOneLocked(now)
	}
	earlyMs := s.putLocked(key, value, ttl, now, existing, exists)
	s.mu.Unlock()

	if earlyMs > 0 && s.notifyEarly != nil {
		s.notifyEarly(earlyMs)
	}
	if evicted && s.onEvict != nil {
		s.onEvict(evictKey, evictValue, evictReason)
	}
}

// setIf atomically evaluates pred(old, exists) under the shard write lock and
// stores (key, value, ttl) only if pred returns true. Lazily expired entries
// are presented to pred as (zero, false) and eagerly removed if pred returns
// false. Passing 0 or another non-positive TTL (other than NoTTL) returns false
// without calling pred or mutating the cache.
func (s *shard[K, V]) setIf(key K, value V, ttl time.Duration, pred func(old V, exists bool) bool) bool {
	if pred == nil {
		panic("cachex: nil predicate")
	}
	if isExpiredTTL(ttl) {
		return false
	}
	stored, earlyMs, evictKey, evictValue, evictReason, evicted := s.setIfLocked(key, value, ttl, pred)
	if earlyMs > 0 && s.notifyEarly != nil {
		s.notifyEarly(earlyMs)
	}
	if evicted && s.onEvict != nil {
		s.onEvict(evictKey, evictValue, evictReason)
	}
	return stored
}

func (s *shard[K, V]) setIfLocked(key K, value V, ttl time.Duration, pred func(old V, exists bool) bool) (
	stored bool, earlyMs int64, evictKey K, evictValue V, evictReason EvictReason, evicted bool,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, 0, evictKey, evictValue, 0, false
	}

	var now int64
	var hasNow bool
	existing, exists := s.items[key]
	if exists {
		expired := false
		if existing.expireAt > 0 {
			now = nowMs(s.epoch)
			hasNow = true
			expired = now >= existing.expireAt
		}
		var zeroV V
		var ok bool
		if expired {
			ok = pred(zeroV, false)
		} else {
			ok = pred(existing.value, true)
		}
		if !ok {
			if expired {
				delete(s.items, key)
				s.maybeCompactOverflowLocked()
				if s.onEvict != nil {
					return false, 0, key, existing.value, EvictExpired, true
				}
			}
			return false, 0, evictKey, evictValue, 0, false
		}
		if s.onEvict != nil {
			evictKey = key
			evictValue = existing.value
			if expired {
				evictReason = EvictExpired
			} else {
				evictReason = EvictReplaced
			}
			evicted = true
		}
		if ttl != NoTTL && !hasNow {
			now = nowMs(s.epoch)
		}
		earlyMs = s.putLocked(key, value, ttl, now, existing, true)
		return true, earlyMs, evictKey, evictValue, evictReason, evicted
	}

	var zeroV V
	if !pred(zeroV, false) {
		return false, 0, evictKey, evictValue, 0, false
	}
	if s.maxEntries > 0 && len(s.items) >= s.maxEntries {
		now = nowMs(s.epoch)
		hasNow = true
		evictKey, evictValue, evictReason, evicted = s.evictOneLocked(now)
	}
	if ttl != NoTTL && !hasNow {
		now = nowMs(s.epoch)
	}
	earlyMs = s.putLocked(key, value, ttl, now, existing, false)
	return true, earlyMs, evictKey, evictValue, evictReason, evicted
}

func (s *shard[K, V]) touch(key K, ttl time.Duration) bool {
	return s.touchCore(key, ttl, nil)
}

func (s *shard[K, V]) touchIf(key K, ttl time.Duration, pred func(value V) bool) bool {
	if pred == nil {
		panic("cachex: nil predicate")
	}
	return s.touchCore(key, ttl, pred)
}

func (s *shard[K, V]) touchCore(key K, ttl time.Duration, pred func(value V) bool) bool {
	updated, earlyMs, evictValue, evictReason, evicted := s.touchLocked(key, ttl, pred)
	if earlyMs > 0 && s.notifyEarly != nil {
		s.notifyEarly(earlyMs)
	}
	if evicted && s.onEvict != nil {
		s.onEvict(key, evictValue, evictReason)
	}
	return updated
}

func (s *shard[K, V]) touchLocked(key K, ttl time.Duration, pred func(value V) bool) (
	updated bool, earlyMs int64, evictValue V, evictReason EvictReason, evicted bool,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, 0, evictValue, 0, false
	}
	existing, exists := s.items[key]
	if !exists {
		return false, 0, evictValue, 0, false
	}
	var now int64
	var hasNow bool
	expired := false
	if existing.expireAt > 0 {
		now = nowMs(s.epoch)
		hasNow = true
		expired = now >= existing.expireAt
	}
	if expired {
		delete(s.items, key)
		s.maybeCompactOverflowLocked()
		if s.onEvict != nil {
			return false, 0, existing.value, EvictExpired, true
		}
		return false, 0, evictValue, 0, false
	}
	if pred != nil && !pred(existing.value) {
		return false, 0, evictValue, 0, false
	}
	if isExpiredTTL(ttl) {
		delete(s.items, key)
		s.maybeCompactOverflowLocked()
		if s.onEvict != nil {
			return true, 0, existing.value, EvictDeleted, true
		}
		return true, 0, evictValue, 0, false
	}
	if ttl != NoTTL && !hasNow {
		now = nowMs(s.epoch)
	}
	earlyMs = s.putLocked(key, existing.value, ttl, now, existing, true)
	return true, earlyMs, evictValue, 0, false
}

func (s *shard[K, V]) putLocked(key K, value V, ttl time.Duration, now int64, existing entry[V], exists bool) int64 {
	expireAt := addTTL(now, ttl)
	if expireAt == 0 {
		s.version++
		s.items[key] = entry[V]{
			value:   value,
			version: s.version &^ versionFlagsMask,
		}
		return 0
	}

	if !s.hasTimed.Load() {
		s.wheel.syncTick(now)
		s.hasTimed.Store(true)
	}

	newBucket, newTier := s.wheel.classify(expireAt)
	if exists && existing.expireAt > 0 {
		if newTier == tierWheel && (existing.version&inWheelFlag) != 0 {
			oldBucket, oldTier := s.wheel.classify(existing.expireAt)
			if oldTier == tierWheel && oldBucket == newBucket && oldBucket > s.wheel.currentTick {
				// Reuse the existing version and 1s wheel slot entry; drainSlot
				// reads the updated expireAt directly from s.items[key].
				s.items[key] = entry[V]{
					value:    value,
					expireAt: expireAt,
					version:  existing.version,
				}
				return 0
			}
		} else if newTier == tierSub && (existing.version&inSubWheelFlag) != 0 {
			_, oldTier := s.wheel.classify(existing.expireAt)
			if oldTier == tierSub {
				oldSub := s.wheel.subIndex(existing.expireAt)
				newSub := s.wheel.subIndex(expireAt)
				if oldSub == newSub && s.wheel.hasSubBit(oldSub) {
					// Reuse the existing version and 5ms sub-wheel slot entry.
					s.items[key] = entry[V]{
						value:    value,
						expireAt: expireAt,
						version:  existing.version,
					}
					return 0
				}
			}
		}
	}

	s.version++
	version := withTierFlag(s.version, newTier)

	notifyMs := int64(0)
	if earlyMs := s.wheel.addClassified(key, version, expireAt, newBucket, newTier); earlyMs > 0 {
		if cur := s.nextEarlyMs.Load(); cur == 0 || earlyMs < cur {
			s.nextEarlyMs.Store(earlyMs)
			notifyMs = earlyMs
		}
	}
	if newTier == tierOverflow {
		s.maybeCompactOverflowLocked()
	}

	s.items[key] = entry[V]{
		value:    value,
		expireAt: expireAt,
		version:  version,
	}
	return notifyMs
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
			// the time wheel / sub-wheel removes the stale entry.
			return zero, 0, false
		}
		return e.value, time.Duration(e.expireAt-now) * time.Millisecond, true
	}
	return e.value, NoTTL, true
}

func (s *shard[K, V]) getWith[R any](key K, fn func(value V) R) (R, bool) {
	var zero R
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.items[key]
	if !ok {
		return zero, false
	}
	if e.expireAt > 0 && nowMs(s.epoch) >= e.expireAt {
		return zero, false
	}
	return fn(e.value), true
}

func (s *shard[K, V]) getMutWith[R any](key K, fn func(value V) (V, R)) (R, bool) {
	res, ok, evictValue, expired := s.getMutWithLocked(key, fn)
	if expired && s.onEvict != nil {
		s.onEvict(key, evictValue, EvictExpired)
	}
	return res, ok
}

func (s *shard[K, V]) getMutWithLocked[R any](key K, fn func(value V) (V, R)) (res R, ok bool, evictValue V, expired bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return res, false, evictValue, false
	}
	e, exists := s.items[key]
	if !exists {
		return res, false, evictValue, false
	}
	if e.expireAt > 0 && nowMs(s.epoch) >= e.expireAt {
		delete(s.items, key)
		s.maybeCompactOverflowLocked()
		if s.onEvict != nil {
			return res, false, e.value, true
		}
		return res, false, evictValue, false
	}
	e.value, res = fn(e.value)
	s.items[key] = e
	return res, true, evictValue, false
}

func (s *shard[K, V]) has(key K) bool {
	s.mu.RLock()
	e, ok := s.items[key]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	return e.expireAt == 0 || nowMs(s.epoch) < e.expireAt
}

// removeEntry removes key under the shard write lock and classifies expiration
// before overflow compaction so compaction latency cannot push a live removal
// across its deadline; plain delete without OnEvict skips clock reads and
// extra map lookup.
func (s *shard[K, V]) removeEntry(key K, classifyExpired bool) (V, EvictReason, bool) {
	var zero V
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return zero, 0, false
	}
	if !classifyExpired {
		delete(s.items, key)
		s.maybeCompactOverflowLocked()
		s.mu.Unlock()
		return zero, 0, false
	}
	existing, exists := s.items[key]
	if !exists {
		s.mu.Unlock()
		return zero, 0, false
	}
	delete(s.items, key)
	reason := EvictDeleted
	if existing.expireAt > 0 && nowMs(s.epoch) >= existing.expireAt {
		reason = EvictExpired
	}
	s.maybeCompactOverflowLocked()
	s.mu.Unlock()
	return existing.value, reason, true
}

func (s *shard[K, V]) take(key K) (V, bool) {
	var zero V
	value, reason, ok := s.removeEntry(key, true)
	if !ok {
		return zero, false
	}
	if reason == EvictExpired {
		if s.onEvict != nil {
			s.onEvict(key, value, EvictExpired)
		}
		return zero, false
	}
	return value, true
}

func (s *shard[K, V]) delete(key K) {
	value, reason, ok := s.removeEntry(key, s.onEvict != nil)
	if ok && s.onEvict != nil {
		s.onEvict(key, value, reason)
	}
}

func (s *shard[K, V]) clear(reason EvictReason) {
	s.clearAndClose(reason, false)
}

func (s *shard[K, V]) close() {
	s.clearAndClose(EvictClosed, true)
}

func (s *shard[K, V]) clearAndClose(reason EvictReason, markClosed bool) {
	var evicted []evictedEntry[K, V]

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	now := nowMs(s.epoch)
	if markClosed {
		s.closed = true
	}
	if s.onEvict != nil && len(s.items) > 0 {
		evicted = make([]evictedEntry[K, V], 0, len(s.items))
		for k, e := range s.items {
			r := reason
			if e.expireAt > 0 && now >= e.expireAt {
				r = EvictExpired
			}
			evicted = append(evicted, evictedEntry[K, V]{key: k, value: e.value, reason: r})
		}
	}
	clear(s.items)
	s.wheel.reset(now)
	s.hasTimed.Store(false)
	s.nextEarlyMs.Store(0)
	s.mu.Unlock()

	for _, item := range evicted {
		if markClosed {
			item.notifyIsolated(s.onEvict)
		} else {
			s.onEvict(item.key, item.value, item.reason)
		}
	}
}

func (s *shard[K, V]) len() int {
	s.mu.RLock()
	n := len(s.items)
	s.mu.RUnlock()
	return n
}

func (s *shard[K, V]) snapshot() []kv[K, V] {
	s.mu.RLock()
	now := nowMs(s.epoch)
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

func withTierFlag(version uint64, tier scheduleTier) uint64 {
	var flag uint64
	switch tier {
	case tierWheel:
		flag = inWheelFlag
	case tierSub:
		flag = inSubWheelFlag
	}
	return (version &^ versionFlagsMask) | flag
}

func (s *shard[K, V]) checkSlotLocked(key K, version uint64, now int64, targetTier scheduleTier, buf *[]evictedEntry[K, V]) (int64, uint64, slotOutcome) {
	cur, ok := s.items[key]
	if !ok || cur.version != version || cur.expireAt <= 0 {
		return 0, 0, slotStale
	}
	if now >= cur.expireAt {
		delete(s.items, key)
		if s.onEvict != nil {
			*buf = append(*buf, evictedEntry[K, V]{key: key, value: cur.value, reason: EvictExpired})
		}
		return 0, 0, slotExpired
	}
	if targetTier != tierNone {
		newVer := withTierFlag(cur.version, targetTier)
		cur.version = newVer
		s.items[key] = cur
		return cur.expireAt, newVer, slotPromote
	}
	return 0, 0, slotStale
}

// onWheelTick advances the 1s wheel, drains due 5ms sub-slots, refreshes
// nextEarlyMs, and pre-sorts overflow completely OUTSIDE s.mu on idle ticks or
// inside the pre-revolution window.
func (s *shard[K, V]) onWheelTick(
	now int64,
	buf []evictedEntry[K, V],
	dispatch func([]evictedEntry[K, V]) []evictedEntry[K, V],
) []evictedEntry[K, V] {
	var sortBatch []expireItem[K]
	var sortGen uint64

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return buf
	}

	didWork := s.wheel.advance(now, func(key K, version uint64, targetTier scheduleTier) (int64, uint64, slotOutcome) {
		return s.checkSlotLocked(key, version, now, targetTier, &buf)
	})
	if s.wheel.shouldPreSortOverflow(didWork) {
		sortBatch, sortGen = s.wheel.takeOverflowForSort()
	}
	s.nextEarlyMs.Store(s.wheel.nextSubExpireMs())
	s.mu.Unlock()

	if len(buf) > 0 {
		buf = dispatch(buf)
	}

	// Off-lock overflow pre-sort: zero lock contention with concurrent Get/Set.
	if len(sortBatch) > 0 {
		slices.SortFunc(sortBatch, compareExpireDesc[K])
		s.mu.Lock()
		if !s.closed {
			s.wheel.returnSortedOverflow(sortBatch, sortGen)
		}
		s.mu.Unlock()
	}

	return buf
}

// onEarlyTick drains due 5ms sub-slots and refreshes nextEarlyMs.
func (s *shard[K, V]) onEarlyTick(
	now int64,
	buf []evictedEntry[K, V],
	dispatch func([]evictedEntry[K, V]) []evictedEntry[K, V],
) []evictedEntry[K, V] {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return buf
	}
	s.wheel.expireSub(now, func(key K, version uint64, targetTier scheduleTier) (int64, uint64, slotOutcome) {
		return s.checkSlotLocked(key, version, now, targetTier, &buf)
	})
	s.nextEarlyMs.Store(s.wheel.nextSubExpireMs())
	s.mu.Unlock()

	if len(buf) > 0 {
		buf = dispatch(buf)
	}
	return buf
}

func (s *shard[K, V]) maybeCompactOverflowLocked() {
	if len(s.wheel.overflow) > sliceCompactMinLen && len(s.wheel.overflow) > 2*len(s.items) {
		s.wheel.compactOverflow(s.isLiveLocked)
	}
}

func (s *shard[K, V]) evictOneLocked(now int64) (K, V, EvictReason, bool) {
	var zeroK K
	var zeroV V
	var victimKey K
	var victim entry[V]
	var hasVictim bool
	sampled := 0
	for k, e := range s.items {
		if e.expireAt > 0 && now >= e.expireAt {
			delete(s.items, k)
			return k, e.value, EvictExpired, true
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
		return victimKey, victim.value, EvictCapacity, true
	}
	return zeroK, zeroV, 0, false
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
		return (cand.version &^ versionFlagsMask) < (cur.version &^ versionFlagsMask)
	default:
		return (cand.version &^ versionFlagsMask) < (cur.version &^ versionFlagsMask)
	}
}
