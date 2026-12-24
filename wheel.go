package cachex

import (
	"cmp"
	"math"
	"math/bits"
	"slices"
)

const (
	slotShrinkCapThreshold = 4096
	sliceCompactMinLen     = 64
	preSortWindowTicks     = 10 // pre-sort overflow during idle ticks near revolution
	preSortCooldownTicks   = 30 // minimum ticks between idle overflow pre-sorts
)

type scheduleTier uint8

const (
	tierNone scheduleTier = iota
	tierSub
	tierWheel
	tierOverflow
)

type slotOutcome uint8

const (
	slotStale slotOutcome = iota
	slotExpired
	slotPromote
)

type wheelItem[K comparable] struct {
	key     K
	version uint64
}

type expireItem[K comparable] struct {
	key      K
	version  uint64
	expireAt int64
}

// timeWheel manages TTL expirations for a single shard using three tiers with
// zero in-lock sorting on the sub-second and 1s hot paths:
//  1. subSlots: 201 x 5ms sub-wheel slots covering [0..1000ms] with a 256-bit
//     occupancy bitset ([4]uint64) for O(1) insert and O(1) TrailingZeros64
//     next-wakeup lookup (<= 5ms precision, zero sorting).
//  2. slots:    fixed 1s floor-indexed wheel slots for medium-term TTLs (up to
//     wheelSize seconds). On slot drain, live entries with remaining sub-second
//     TTL promote directly into subSlots in O(1).
//  3. overflow: entries beyond one wheel revolution (lazily sorted descending
//     by expireAt; pre-sorted outside the shard lock during idle ticks).
type timeWheel[K comparable] struct {
	slots                [][]wheelItem[K] // lazily allocated on first tierWheel insert
	wheelSize            int
	subSlots             [][]wheelItem[K] // lazily allocated on first sub-second entry
	subMask              [4]uint64
	tickMs               int64
	startMs              int64
	currentTick          int64
	overflow             []expireItem[K]
	overflowSorted       bool
	lastOverflowSortTick int64
	epochGen             uint64 // incremented on reset to invalidate in-flight off-lock sorts
}

func newTimeWheel[K comparable](wheelSize int, tickMs, startMs int64) timeWheel[K] {
	return timeWheel[K]{
		wheelSize:      wheelSize,
		tickMs:         tickMs,
		startMs:        startMs,
		overflowSorted: true,
	}
}

func (w *timeWheel[K]) ensureSlots() {
	if w.slots == nil {
		w.slots = make([][]wheelItem[K], w.wheelSize)
	}
}

func (w *timeWheel[K]) ensureSubSlots() {
	if w.subSlots == nil {
		w.subSlots = make([][]wheelItem[K], subWheelSlots)
	}
}

// syncTick aligns currentTick to now while keeping startMs phase-locked to the
// cache's 1s wheel ticks. Only valid when the wheel has no scheduled items.
func (w *timeWheel[K]) syncTick(now int64) {
	if now > w.startMs {
		w.currentTick = (now - w.startMs) / w.tickMs
	} else {
		w.currentTick = 0
	}
}

func (w *timeWheel[K]) baseMs() int64 {
	return w.startMs + w.currentTick*w.tickMs
}

func (w *timeWheel[K]) bucket(expireAt int64) int64 {
	diff := expireAt - w.startMs
	if diff <= 0 {
		return 0
	}
	return diff / w.tickMs
}

func (w *timeWheel[K]) subIndex(expireAt int64) int {
	offset := expireAt - w.baseMs()
	if offset <= 0 {
		return 0
	}
	idx := int((offset + subTickMs - 1) / subTickMs)
	if idx >= subWheelSlots {
		idx = subWheelSlots - 1
	}
	return idx
}

func (w *timeWheel[K]) subFireMs(subIdx int) int64 {
	return w.baseMs() + int64(subIdx)*subTickMs
}

func (w *timeWheel[K]) setSubBit(idx int) {
	w.subMask[idx>>6] |= 1 << (uint(idx) & 63)
}

func (w *timeWheel[K]) clearSubBit(idx int) {
	w.subMask[idx>>6] &^= 1 << (uint(idx) & 63)
}

func (w *timeWheel[K]) hasSubBit(idx int) bool {
	return (w.subMask[idx>>6] & (1 << (uint(idx) & 63))) != 0
}

func (w *timeWheel[K]) classify(expireAt int64) (bucket int64, tier scheduleTier) {
	b := w.bucket(expireAt)
	delta := b - w.currentTick
	if delta <= 0 {
		return b, tierSub
	}
	if delta <= int64(w.wheelSize) {
		return b, tierWheel
	}
	return b, tierOverflow
}

// addClassified inserts (key, version, expireAt) using a precomputed (bucket, tier)
// from classify, avoiding redundant division on the write hot path.
// When tier == tierSub, it returns the sub-slot's fire timestamp (> 0).
func (w *timeWheel[K]) addClassified(key K, version uint64, expireAt, bucket int64, tier scheduleTier) int64 {
	switch tier {
	case tierSub:
		subIdx := w.subIndex(expireAt)
		w.addSub(subIdx, key, version)
		return w.subFireMs(subIdx)
	case tierWheel:
		w.ensureSlots()
		idx := int(bucket % int64(w.wheelSize))
		w.slots[idx] = append(w.slots[idx], wheelItem[K]{key: key, version: version})
		return 0
	default:
		w.overflow = append(w.overflow, expireItem[K]{
			key:      key,
			version:  version,
			expireAt: expireAt,
		})
		w.overflowSorted = false
		return 0
	}
}

func (w *timeWheel[K]) addSub(subIdx int, key K, version uint64) {
	w.ensureSubSlots()
	w.subSlots[subIdx] = append(w.subSlots[subIdx], wheelItem[K]{key: key, version: version})
	w.setSubBit(subIdx)
}

// nextSubExpireMs returns the earliest scheduled 5ms sub-slot fire timestamp
// in O(1) using TrailingZeros64, or 0 if no sub-slots are occupied.
func (w *timeWheel[K]) nextSubExpireMs() int64 {
	for wordIdx, word := range w.subMask {
		if word != 0 {
			subIdx := (wordIdx << 6) + bits.TrailingZeros64(word)
			return w.subFireMs(subIdx)
		}
	}
	return 0
}

// drainSubUpTo drains all occupied sub-slots with index <= maxSub (inclusive)
// using the bitset. It reports whether any live work occurred.
func (w *timeWheel[K]) drainSubUpTo(maxSub int, onItem func(key K, version uint64, targetTier scheduleTier) (int64, uint64, slotOutcome)) bool {
	if maxSub < 0 {
		return false
	}
	if maxSub >= subWheelSlots {
		maxSub = subWheelSlots - 1
	}
	didWork := false
	maxWord := maxSub >> 6
	for wordIdx := 0; wordIdx <= maxWord; wordIdx++ {
		word := w.subMask[wordIdx]
		if word == 0 {
			continue
		}
		if wordIdx == maxWord {
			rem := uint(maxSub & 63)
			if rem < 63 {
				word &= (uint64(1) << (rem + 1)) - 1
			}
		}
		for word != 0 {
			tz := bits.TrailingZeros64(word)
			subIdx := (wordIdx << 6) + tz
			if w.drainSubSlot(subIdx, onItem) {
				didWork = true
			}
			word &= word - 1
		}
	}
	return didWork
}

func (w *timeWheel[K]) drainSubSlot(subIdx int, onItem func(key K, version uint64, targetTier scheduleTier) (int64, uint64, slotOutcome)) bool {
	slot := w.subSlots[subIdx]
	w.clearSubBit(subIdx)
	if len(slot) == 0 {
		return false
	}
	didWork := false
	for _, item := range slot {
		if _, _, outcome := onItem(item.key, item.version, tierNone); outcome == slotExpired {
			didWork = true
		}
	}
	clear(slot)
	if cap(slot) > slotShrinkCapThreshold {
		w.subSlots[subIdx] = nil
	} else {
		w.subSlots[subIdx] = slot[:0]
	}
	return didWork
}

// expireSub drains all sub-slots due at or before now.
func (w *timeWheel[K]) expireSub(now int64, onItem func(key K, version uint64, targetTier scheduleTier) (int64, uint64, slotOutcome)) bool {
	diff := now - w.baseMs()
	if diff < 0 {
		return false
	}
	return w.drainSubUpTo(int(diff/subTickMs), onItem)
}

// advance advances the 1s wheel up to now:
//  1. Drains all remaining sub-slots of the previous 1s bucket (all <= now).
//  2. Advances currentTick and drains each due 1s wheel slot; live entries with
//     remaining sub-second TTL promote directly into the new sub-wheel in O(1)
//     with their version tier flag updated.
//  3. Promotes live overflow entries on revolution boundaries (filtering
//     zombies and updating version tier flags).
//  4. Drains any newly promoted sub-slots already due at now.
//
// It reports whether any live expiration or promotion occurred.
func (w *timeWheel[K]) advance(
	now int64,
	onItem func(key K, version uint64, targetTier scheduleTier) (int64, uint64, slotOutcome),
) bool {
	if now <= w.startMs {
		return false
	}
	nowTick := (now - w.startMs) / w.tickMs
	if nowTick <= w.currentTick {
		return w.expireSub(now, onItem)
	}

	// Drain all remaining sub-slots from the finishing 1s bucket before shifting baseMs.
	didWork := w.drainSubUpTo(subWheelSlots-1, onItem)

	n := int64(w.wheelSize)
	if len(w.slots) == 0 && len(w.overflow) == 0 {
		w.currentTick = nowTick
	} else if nowTick-w.currentTick >= n {
		w.currentTick = nowTick
		for i := range w.slots {
			if w.drainSlot(i, onItem) {
				didWork = true
			}
		}
		if w.promoteOverflow(now, onItem) {
			didWork = true
		}
	} else {
		for w.currentTick < nowTick {
			w.currentTick++
			if len(w.slots) > 0 {
				idx := int(w.currentTick % n)
				if w.drainSlot(idx, onItem) {
					didWork = true
				}
			}
			if w.currentTick%n == 0 {
				if w.promoteOverflow(now, onItem) {
					didWork = true
				}
			}
		}
	}

	if w.expireSub(now, onItem) {
		didWork = true
	}
	return didWork
}

func (w *timeWheel[K]) drainSlot(idx int, onItem func(key K, version uint64, targetTier scheduleTier) (int64, uint64, slotOutcome)) bool {
	slot := w.slots[idx]
	if len(slot) == 0 {
		return false
	}
	// Main 1s slots sit idle for an entire wheel revolution (default 1h);
	// release their backing arrays immediately upon drain while keeping small
	// buffer reuse for high-frequency 5ms sub-slots.
	w.slots[idx] = nil
	didWork := false
	for _, item := range slot {
		expireAt, promotedVer, outcome := onItem(item.key, item.version, tierSub)
		switch outcome {
		case slotExpired:
			didWork = true
		case slotPromote:
			subIdx := w.subIndex(expireAt)
			w.addSub(subIdx, item.key, promotedVer)
			didWork = true
		}
	}
	return didWork
}

// shouldPreSortOverflow reports whether this wheel tick should detach and
// pre-sort overflow outside the shard lock:
//   - Always triggers inside preSortWindowTicks before revolution (even when
//     didWork is true) so busy shards avoid in-lock revolution sorts.
//   - Otherwise triggers on idle ticks (!didWork) after preSortCooldownTicks.
func (w *timeWheel[K]) shouldPreSortOverflow(didWork bool) bool {
	if w.overflowSorted || len(w.overflow) == 0 {
		return false
	}
	n := int64(w.wheelSize)
	ticksUntilRev := n - (w.currentTick % n)
	if ticksUntilRev <= preSortWindowTicks {
		return true
	}
	return !didWork && w.currentTick-w.lastOverflowSortTick >= preSortCooldownTicks
}

// takeOverflowForSort detaches the overflow slice so the caller can sort it
// outside the shard lock without blocking concurrent Get/Set operations.
func (w *timeWheel[K]) takeOverflowForSort() ([]expireItem[K], uint64) {
	batch := w.overflow
	w.overflow = nil
	w.overflowSorted = true
	w.lastOverflowSortTick = w.currentTick
	return batch, w.epochGen
}

// returnSortedOverflow re-attaches an off-lock sorted overflow slice.
// If reset occurred while sorting (epochGen changed), the stale batch is discarded.
func (w *timeWheel[K]) returnSortedOverflow(sortedBatch []expireItem[K], gen uint64) {
	if w.epochGen != gen {
		return
	}
	if len(w.overflow) == 0 {
		w.overflow = sortedBatch
		w.overflowSorted = true
		return
	}
	// Concurrent Sets appended new entries while sorting; keep sortedBatch as prefix.
	w.overflow = append(sortedBatch, w.overflow...)
	w.overflowSorted = false
}

func (w *timeWheel[K]) sortOverflow() {
	slices.SortFunc(w.overflow, compareExpireDesc[K])
	w.overflowSorted = true
	w.lastOverflowSortTick = w.currentTick
}

func (w *timeWheel[K]) promoteOverflow(now int64, onItem func(key K, version uint64, targetTier scheduleTier) (int64, uint64, slotOutcome)) bool {
	if len(w.overflow) == 0 {
		return false
	}
	if !w.overflowSorted {
		w.sortOverflow()
	}

	n := int64(w.wheelSize)
	// Promote items with bucket <= currentTick + n, i.e., expireAt < startMs + (currentTick + n + 1) * tickMs.
	windowTicks := w.currentTick + n + 1
	var windowEnd int64
	if windowTicks > (math.MaxInt64-w.startMs)/w.tickMs {
		windowEnd = math.MaxInt64
	} else {
		windowEnd = w.startMs + windowTicks*w.tickMs - 1
	}

	cut := findExpireCut(w.overflow, windowEnd)
	if cut == len(w.overflow) {
		return false
	}

	didWork := false
	for _, item := range w.overflow[cut:] {
		if item.expireAt <= now {
			if _, _, outcome := onItem(item.key, item.version, tierNone); outcome == slotExpired {
				didWork = true
			}
			continue
		}
		b := w.bucket(item.expireAt)
		targetTier := tierWheel
		if b <= w.currentTick {
			targetTier = tierSub
		}
		expireAt, promotedVer, outcome := onItem(item.key, item.version, targetTier)
		switch outcome {
		case slotExpired:
			didWork = true
		case slotPromote:
			if targetTier == tierSub {
				subIdx := w.subIndex(expireAt)
				w.addSub(subIdx, item.key, promotedVer)
			} else {
				w.ensureSlots()
				idx := int(b % n)
				w.slots[idx] = append(w.slots[idx], wheelItem[K]{key: item.key, version: promotedVer})
			}
			didWork = true
		}
	}

	clear(w.overflow[cut:])
	w.overflow = w.overflow[:cut]
	w.shrinkOverflowIfEmpty()
	return didWork
}

// compactOverflow drops zombie entries (overwritten or deleted keys) from the
// overflow slice while preserving its sorted state.
func (w *timeWheel[K]) compactOverflow(isLive func(key K, version uint64) bool) {
	n := 0
	for _, item := range w.overflow {
		if isLive(item.key, item.version) {
			w.overflow[n] = item
			n++
		}
	}
	clear(w.overflow[n:])
	w.overflow = w.overflow[:n]
	w.shrinkOverflowIfEmpty()
}

func (w *timeWheel[K]) shrinkOverflowIfEmpty() {
	if len(w.overflow) == 0 && cap(w.overflow) > slotShrinkCapThreshold {
		w.overflow = nil
	}
}

func (w *timeWheel[K]) reset(now int64) {
	w.slots = nil
	for wordIdx, word := range w.subMask {
		for word != 0 {
			tz := bits.TrailingZeros64(word)
			subIdx := (wordIdx << 6) + tz
			slot := w.subSlots[subIdx]
			clear(slot)
			if cap(slot) > slotShrinkCapThreshold {
				w.subSlots[subIdx] = nil
			} else {
				w.subSlots[subIdx] = slot[:0]
			}
			word &= word - 1
		}
		w.subMask[wordIdx] = 0
	}

	if len(w.overflow) > 0 {
		clear(w.overflow)
		w.overflow = w.overflow[:0]
	}
	w.shrinkOverflowIfEmpty()
	w.overflowSorted = true
	w.syncTick(now)
	w.lastOverflowSortTick = w.currentTick
	w.epochGen++
}

func compareExpireDesc[K comparable](a, b expireItem[K]) int {
	// Descending by expireAt so the earliest expirations sit at the tail.
	return cmp.Compare(b.expireAt, a.expireAt)
}

// findExpireCut binary-searches a descending-sorted slice for the first index
// where expireAt <= limit.
func findExpireCut[K comparable](items []expireItem[K], limit int64) int {
	lo, hi := 0, len(items)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if items[mid].expireAt > limit {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}
