package cachex

import (
	"cmp"
	"math"
	"slices"
)

const (
	slotShrinkCapThreshold = 4096
	overflowCompactMinLen  = 64
)

type wheelItem[K comparable] struct {
	key     K
	version uint64
}

type overflowItem[K comparable] struct {
	key      K
	version  uint64
	expireAt int64
}

// timeWheel manages TTL expirations for a single shard.
// Near-term expirations (within one full wheel revolution) live in O(1) wheel
// slots. Longer TTLs are appended to a lazily-sorted overflow slice kept in
// descending expireAt order so expiring/promotable items pop from the tail.
type timeWheel[K comparable] struct {
	slots          [][]wheelItem[K]
	tickNs         int64
	startNs        int64
	currentTick    int64
	overflow    []overflowItem[K]
	sorted      bool
}

func newTimeWheel[K comparable](wheelSize int, tickNs, startNs int64) timeWheel[K] {
	return timeWheel[K]{
		slots:   make([][]wheelItem[K], wheelSize),
		tickNs:  tickNs,
		startNs: startNs,
		sorted:  true,
	}
}

func (w *timeWheel[K]) targetTick(expireAt int64) int64 {
	diff := expireAt - w.startNs
	if diff <= 0 {
		return 0
	}
	if diff > math.MaxInt64-(w.tickNs-1) {
		return math.MaxInt64 / w.tickNs
	}
	return (diff + w.tickNs - 1) / w.tickNs
}

func (w *timeWheel[K]) scheduledTick(expireAt int64) (tick int64, inWheel bool) {
	t := w.targetTick(expireAt)
	delta := t - w.currentTick
	if delta <= 0 {
		t = w.currentTick + 1
		delta = 1
	}
	if delta <= int64(len(w.slots)) {
		return t, true
	}
	return t, false
}

// add schedules (key, version) for expiration and reports whether it was placed
// directly in a time-wheel slot (true) or in the overflow slice (false).
func (w *timeWheel[K]) add(key K, version uint64, expireAt int64) bool {
	t, inWheel := w.scheduledTick(expireAt)
	if inWheel {
		idx := int(t % int64(len(w.slots)))
		w.slots[idx] = append(w.slots[idx], wheelItem[K]{key: key, version: version})
		return true
	}
	w.overflow = append(w.overflow, overflowItem[K]{
		key:      key,
		version:  version,
		expireAt: expireAt,
	})
	w.sorted = false
	return false
}

func (w *timeWheel[K]) advance(now int64, onExpire func(key K, version uint64)) {
	if now <= w.startNs {
		return
	}
	nowTick := (now - w.startNs) / w.tickNs
	if nowTick <= w.currentTick {
		return
	}
	n := int64(len(w.slots))
	if nowTick-w.currentTick >= n {
		for i := range w.slots {
			w.drainSlot(i, onExpire)
		}
		w.currentTick = nowTick
		w.promoteOverflow(now, onExpire)
		return
	}
	for w.currentTick < nowTick {
		w.currentTick++
		idx := int(w.currentTick % n)
		w.drainSlot(idx, onExpire)
		if w.currentTick%n == 0 {
			w.promoteOverflow(now, onExpire)
		}
	}
}

func (w *timeWheel[K]) drainSlot(idx int, onExpire func(key K, version uint64)) {
	slot := w.slots[idx]
	if len(slot) == 0 {
		return
	}
	for _, item := range slot {
		onExpire(item.key, item.version)
	}
	clear(slot)
	if cap(slot) > slotShrinkCapThreshold {
		w.slots[idx] = nil
	} else {
		w.slots[idx] = slot[:0]
	}
}

func (w *timeWheel[K]) promoteOverflow(now int64, onExpire func(key K, version uint64)) {
	if len(w.overflow) == 0 {
		return
	}
	if !w.sorted {
		slices.SortFunc(w.overflow, func(a, b overflowItem[K]) int {
			// Descending by expireAt so the earliest expirations sit at the tail.
			return cmp.Compare(b.expireAt, a.expireAt)
		})
		w.sorted = true
	}

	n := int64(len(w.slots))
	windowTicks := w.currentTick + n
	var windowEnd int64
	if windowTicks > (math.MaxInt64-w.startNs)/w.tickNs {
		windowEnd = math.MaxInt64
	} else {
		windowEnd = w.startNs + windowTicks*w.tickNs
	}

	// Binary search for the first index where expireAt <= windowEnd.
	lo, hi := 0, len(w.overflow)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if w.overflow[mid].expireAt > windowEnd {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	cut := lo
	if cut == len(w.overflow) {
		return
	}

	for _, item := range w.overflow[cut:] {
		if item.expireAt <= now {
			onExpire(item.key, item.version)
			continue
		}
		t := w.targetTick(item.expireAt)
		if t <= w.currentTick {
			t = w.currentTick + 1
		}
		idx := int(t % n)
		w.slots[idx] = append(w.slots[idx], wheelItem[K]{key: item.key, version: item.version})
	}

	clear(w.overflow[cut:])
	w.overflow = w.overflow[:cut]
	w.shrinkOverflowIfEmpty()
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
	if len(w.overflow) > 0 {
		clear(w.overflow)
		w.overflow = w.overflow[:0]
	}
	w.shrinkOverflowIfEmpty()
	w.sorted = true
	w.startNs = now
	w.currentTick = 0
}
