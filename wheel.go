package cachex

import (
	"cmp"
	"math"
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
	tierNear scheduleTier = iota + 1
	tierWheel
	tierOverflow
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

// timeWheel manages TTL expirations for a single shard using three tiers:
//  1. near:     entries expiring before the next 1s wheel tick (lazily sorted
//     descending by expireAt so earliest items pop from the tail for <= 5ms accuracy).
//  2. slots:    fixed 1s floor-indexed wheel slots for medium-term TTLs (up to
//     wheelSize seconds). On slot drain, entries with remaining sub-second TTL
//     are promoted into near using their latest expireAt from the shard map.
//  3. overflow: entries beyond one wheel revolution (lazily sorted descending
//     by expireAt; pre-sorted during idle ticks to avoid colliding with expirations).
type timeWheel[K comparable] struct {
	slots                [][]wheelItem[K]
	tickMs               int64
	startMs              int64
	currentTick          int64
	near                 []expireItem[K]
	nearSorted           bool
	overflow             []expireItem[K]
	overflowSorted       bool
	lastOverflowSortTick int64
}

func newTimeWheel[K comparable](wheelSize int, tickMs, startMs int64) timeWheel[K] {
	return timeWheel[K]{
		slots:          make([][]wheelItem[K], wheelSize),
		tickMs:         tickMs,
		startMs:        startMs,
		nearSorted:     true,
		overflowSorted: true,
	}
}

func (w *timeWheel[K]) bucket(expireAt int64) int64 {
	diff := expireAt - w.startMs
	if diff <= 0 {
		return 0
	}
	return diff / w.tickMs
}

func (w *timeWheel[K]) classify(expireAt int64) (bucket int64, tier scheduleTier) {
	b := w.bucket(expireAt)
	delta := b - w.currentTick
	if delta <= 0 {
		return b, tierNear
	}
	if delta <= int64(len(w.slots)) {
		return b, tierWheel
	}
	return b, tierOverflow
}

// add schedules (key, version, expireAt) into the appropriate tier and returns
// which tier accepted the entry.
func (w *timeWheel[K]) add(key K, version uint64, expireAt int64) scheduleTier {
	b, tier := w.classify(expireAt)
	switch tier {
	case tierNear:
		w.addNear(key, version, expireAt)
	case tierWheel:
		idx := int(b % int64(len(w.slots)))
		w.slots[idx] = append(w.slots[idx], wheelItem[K]{key: key, version: version})
	default:
		w.overflow = append(w.overflow, expireItem[K]{
			key:      key,
			version:  version,
			expireAt: expireAt,
		})
		w.overflowSorted = false
	}
	return tier
}

func (w *timeWheel[K]) addNear(key K, version uint64, expireAt int64) {
	w.near = append(w.near, expireItem[K]{
		key:      key,
		version:  version,
		expireAt: expireAt,
	})
	w.nearSorted = false
}

// advance advances the wheel up to now.
// onSlotItem is called for each wheel slot entry; if it returns (expireAt, true)
// with expireAt > now, the entry is promoted into the sub-tick near slice.
// onExpire is called for overflow entries whose expireAt is already <= now.
// It reports whether any slot or overflow promotion work occurred.
func (w *timeWheel[K]) advance(
	now int64,
	onSlotItem func(key K, version uint64) (expireAt int64, promote bool),
	onExpire func(key K, version uint64),
) bool {
	if now <= w.startMs {
		return false
	}
	nowTick := (now - w.startMs) / w.tickMs
	if nowTick <= w.currentTick {
		return false
	}
	n := int64(len(w.slots))
	didWork := false
	if nowTick-w.currentTick >= n {
		for i := range w.slots {
			if w.drainSlot(i, onSlotItem) {
				didWork = true
			}
		}
		w.currentTick = nowTick
		if w.promoteOverflow(now, onExpire) {
			didWork = true
		}
		return didWork
	}
	for w.currentTick < nowTick {
		w.currentTick++
		idx := int(w.currentTick % n)
		if w.drainSlot(idx, onSlotItem) {
			didWork = true
		}
		if w.currentTick%n == 0 {
			if w.promoteOverflow(now, onExpire) {
				didWork = true
			}
		}
	}
	return didWork
}

func (w *timeWheel[K]) drainSlot(idx int, onSlotItem func(key K, version uint64) (int64, bool)) bool {
	slot := w.slots[idx]
	if len(slot) == 0 {
		return false
	}
	for _, item := range slot {
		if expireAt, promote := onSlotItem(item.key, item.version); promote {
			w.addNear(item.key, item.version, expireAt)
		}
	}
	clear(slot)
	if cap(slot) > slotShrinkCapThreshold {
		w.slots[idx] = nil
	} else {
		w.slots[idx] = slot[:0]
	}
	return true
}

// expireNear pops and expires all entries in near with expireAt <= now.
// It reports whether any entries were popped.
func (w *timeWheel[K]) expireNear(now int64, onExpire func(key K, version uint64)) bool {
	if len(w.near) == 0 {
		return false
	}
	if !w.nearSorted {
		slices.SortFunc(w.near, compareExpireDesc[K])
		w.nearSorted = true
	}

	cut := findExpireCut(w.near, now)
	if cut == len(w.near) {
		return false
	}
	for _, item := range w.near[cut:] {
		onExpire(item.key, item.version)
	}
	clear(w.near[cut:])
	w.near = w.near[:cut]
	w.shrinkNearIfEmpty()
	return true
}

// nextNearExpire returns the earliest live expireAt in near, dropping any
// zombie entries at the tail. Returns 0 if near is empty.
func (w *timeWheel[K]) nextNearExpire(isLive func(key K, version uint64) bool) int64 {
	if len(w.near) == 0 {
		return 0
	}
	if !w.nearSorted {
		slices.SortFunc(w.near, compareExpireDesc[K])
		w.nearSorted = true
	}
	for len(w.near) > 0 {
		last := w.near[len(w.near)-1]
		if isLive(last.key, last.version) {
			return last.expireAt
		}
		w.near[len(w.near)-1] = expireItem[K]{}
		w.near = w.near[:len(w.near)-1]
	}
	w.shrinkNearIfEmpty()
	return 0
}

// maybePreSortOverflow sorts the overflow slice during idle wheel ticks so that
// revolution-time promotion avoids colliding with expiration bursts.
func (w *timeWheel[K]) maybePreSortOverflow() {
	if w.overflowSorted || len(w.overflow) == 0 {
		return
	}
	n := int64(len(w.slots))
	ticksUntilRev := n - (w.currentTick % n)
	if ticksUntilRev <= preSortWindowTicks || w.currentTick-w.lastOverflowSortTick >= preSortCooldownTicks {
		w.sortOverflow()
	}
}

func (w *timeWheel[K]) sortOverflow() {
	slices.SortFunc(w.overflow, compareExpireDesc[K])
	w.overflowSorted = true
	w.lastOverflowSortTick = w.currentTick
}

func (w *timeWheel[K]) promoteOverflow(now int64, onExpire func(key K, version uint64)) bool {
	if len(w.overflow) == 0 {
		return false
	}
	if !w.overflowSorted {
		w.sortOverflow()
	}

	n := int64(len(w.slots))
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

	for _, item := range w.overflow[cut:] {
		if item.expireAt <= now {
			onExpire(item.key, item.version)
			continue
		}
		b := w.bucket(item.expireAt)
		if b <= w.currentTick {
			w.addNear(item.key, item.version, item.expireAt)
			continue
		}
		idx := int(b % n)
		w.slots[idx] = append(w.slots[idx], wheelItem[K]{key: item.key, version: item.version})
	}

	clear(w.overflow[cut:])
	w.overflow = w.overflow[:cut]
	w.shrinkOverflowIfEmpty()
	return true
}

func (w *timeWheel[K]) compactNear(isLive func(key K, version uint64) bool) {
	n := 0
	for _, item := range w.near {
		if isLive(item.key, item.version) {
			w.near[n] = item
			n++
		}
	}
	clear(w.near[n:])
	w.near = w.near[:n]
	w.shrinkNearIfEmpty()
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

func (w *timeWheel[K]) shrinkNearIfEmpty() {
	if len(w.near) == 0 && cap(w.near) > slotShrinkCapThreshold {
		w.near = nil
	}
}

func (w *timeWheel[K]) shrinkOverflowIfEmpty() {
	if len(w.overflow) == 0 && cap(w.overflow) > slotShrinkCapThreshold {
		w.overflow = nil
	}
}

func (w *timeWheel[K]) reset(now int64) {
	for i, slot := range w.slots {
		if len(slot) > 0 {
			clear(slot)
			if cap(slot) > slotShrinkCapThreshold {
				w.slots[i] = nil
			} else {
				w.slots[i] = slot[:0]
			}
		}
	}
	if len(w.near) > 0 {
		clear(w.near)
		w.near = w.near[:0]
	}
	w.shrinkNearIfEmpty()
	w.nearSorted = true

	if len(w.overflow) > 0 {
		clear(w.overflow)
		w.overflow = w.overflow[:0]
	}
	w.shrinkOverflowIfEmpty()
	w.overflowSorted = true
	w.startMs = now
	w.currentTick = 0
	w.lastOverflowSortTick = 0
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
