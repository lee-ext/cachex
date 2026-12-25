package cachex

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"
)

func TestBasicSetGetDeleteClear(t *testing.T) {
	c := NewBuilder[string, int]().Shards(4).DefaultTTL(NoTTL).Build()
	defer c.Close()

	if _, ok := c.Get("missing"); ok {
		t.Fatal("expected missing key to return ok=false")
	}

	c.Set("a", 1)
	c.WithTTL(time.Minute).Set("b", 2)

	if v, ok := c.Get("a"); !ok || v != 1 {
		t.Fatalf("Get(a) = (%d, %v), want (1, true)", v, ok)
	}
	if v, ok := c.Get("b"); !ok || v != 2 {
		t.Fatalf("Get(b) = (%d, %v), want (2, true)", v, ok)
	}
	if !c.Has("a") || c.Has("missing") {
		t.Fatal("unexpected Has result")
	}
	if got := c.Len(); got != 2 {
		t.Fatalf("Len() = %d, want 2", got)
	}

	c.Delete("a")
	if _, ok := c.Get("a"); ok {
		t.Fatal("expected deleted key to be absent")
	}
	if got := c.Len(); got != 1 {
		t.Fatalf("Len() = %d, want 1", got)
	}

	c.Clear()
	if got := c.Len(); got != 0 {
		t.Fatalf("Len() after Clear = %d, want 0", got)
	}
}

func TestNewAndBuilderReuse(t *testing.T) {
	// Default constructor New[K, V]() works with default settings.
	c1 := New[string, int]()
	defer c1.Close()
	if len(c1.shards) != defaultShards {
		t.Fatalf("New() shards = %d, want %d", len(c1.shards), defaultShards)
	}
	c1.WithTTL(time.Minute).Set("k", 7)
	if v, ok := c1.Get("k"); !ok || v != 7 {
		t.Fatalf("Get(k) = (%d, %v), want (7, true)", v, ok)
	}

	// Zero-value Builder works safely with defaults.
	var zeroBuilder Builder[string, int]
	c2 := zeroBuilder.Build()
	defer c2.Close()
	if len(c2.shards) != defaultShards {
		t.Fatalf("zero Builder shards = %d, want %d", len(c2.shards), defaultShards)
	}

	// Immutable Builder copies do not mutate the base builder.
	base := NewBuilder[string, int]().Shards(4)
	c3 := base.Shards(8).Build()
	defer c3.Close()
	c4 := base.Build()
	defer c4.Close()
	if len(c3.shards) != 8 || len(c4.shards) != 4 {
		t.Fatalf("builder isolation failed: c3=%d c4=%d, want 8 and 4", len(c3.shards), len(c4.shards))
	}
}

func TestDefaultTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, string]().
			Shards(1).
			DefaultTTL(5 * time.Second).
			WheelSize(60).
			Build()
		defer c.Close()

		c.Set("default", "v1")
		c.WithTTL(NoTTL).Set("perm", "v2")
		if !c.SetIf("nx", "v3", func(_ string, exists bool) bool { return !exists }) {
			t.Fatal("expected SetIf insert-if-absent to succeed")
		}

		// Touch renews "default" after 3s with another 5s default TTL.
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if !c.Touch("default") {
			t.Fatal("expected Touch to succeed")
		}

		// At t=6s: "nx" expired (5s), "default" still alive (renewed at 3s -> 8s), "perm" alive.
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if _, ok := c.Get("nx"); ok {
			t.Fatal("expected nx to expire after default TTL")
		}
		if v, ok := c.Get("default"); !ok || v != "v1" {
			t.Fatalf("expected default to remain alive after Touch, got (%q, %v)", v, ok)
		}
		if v, ttl, ok := c.GetWithTTL("perm"); !ok || v != "v2" || ttl != NoTTL {
			t.Fatalf("GetWithTTL(perm) = (%q, %v, %v), want (v2, NoTTL, true)", v, ttl, ok)
		}

		// At t=9s: "default" expired, "perm" still alive.
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if _, ok := c.Get("default"); ok {
			t.Fatal("expected default to expire after renewed TTL")
		}
		if !c.Has("perm") {
			t.Fatal("expected perm to never expire")
		}
	})
}

func TestPanicWithoutDefaultTTL(t *testing.T) {
	assertPanics := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("%s: expected panic, got nil", name)
			}
		}()
		fn()
	}

	c := NewBuilder[string, int]().Shards(4).Build()
	defer c.Close()

	assertPanics("Set", func() { c.Set("k", 1) })
	assertPanics("SetIf", func() { c.SetIf("k", 1, func(_ int, exists bool) bool { return !exists }) })
	assertPanics("Touch", func() { c.Touch("k") })
	assertPanics("TouchIf", func() { c.TouchIf("k", func(_ int) bool { return true }) })
	assertPanics("DefaultTTL(0)", func() { NewBuilder[string, int]().DefaultTTL(0).Build() })
	assertPanics("DefaultTTL(-5s)", func() { NewBuilder[string, int]().DefaultTTL(-5 * time.Second).Build() })

	// WithTTL scope methods must still work without DefaultTTL.
	scope := c.WithTTL(time.Minute)
	scope.Set("k", 1)
	if v, ok := c.Get("k"); !ok || v != 1 {
		t.Fatalf("Get(k) = (%d, %v), want (1, true)", v, ok)
	}
	if !scope.SetIf("k2", 2, func(_ int, exists bool) bool { return !exists }) {
		t.Fatal("expected WithTTL().SetIf to succeed without DefaultTTL")
	}
	if !scope.Touch("k") {
		t.Fatal("expected WithTTL().Touch to succeed without DefaultTTL")
	}
	if !scope.TouchIf("k", func(v int) bool { return v == 1 }) {
		t.Fatal("expected WithTTL().TouchIf to succeed without DefaultTTL")
	}
}

func TestComparableStructKey(t *testing.T) {
	type compositeKey struct {
		tenant string
		id     int64
	}
	c := NewBuilder[compositeKey, string]().Shards(8).DefaultTTL(NoTTL).Build()
	defer c.Close()

	k := compositeKey{tenant: "acme", id: 42}
	c.Set(k, "hello")
	if v, ok := c.Get(k); !ok || v != "hello" {
		t.Fatalf("Get(%+v) = (%q, %v), want (%q, true)", k, v, ok, "hello")
	}
}

func TestLazyExpirationBeforeTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Test shard lazy expiration directly without running the background loop.
		var s shard[string, string]
		s.init(time.Now(), defaultConfig(), 0, nil, nil)

		s.set("k", "v", 500*time.Millisecond)
		if v, _, ok := s.get("k"); !ok || v != "v" {
			t.Fatalf("expected live key before TTL, got (%q, %v)", v, ok)
		}

		time.Sleep(500 * time.Millisecond)
		synctest.Wait()

		if _, _, ok := s.get("k"); ok {
			t.Fatal("expected expired key to be rejected lazily on Get")
		}
	})
}

func TestSubTickPrecisionWithin5ms(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ttls := []time.Duration{
			20 * time.Millisecond,
			50 * time.Millisecond,
			350 * time.Millisecond,
			1250 * time.Millisecond,
			3250 * time.Millisecond,
			12350 * time.Millisecond, // lands in overflow, then wheel, then sub-wheel
		}

		start := time.Now()
		firedAt := make([]atomic.Int64, len(ttls))

		// 10s wheel window: tests sub-wheel (<1s), wheel (1..10s), and overflow (>10s).
		c := NewBuilder[int, struct{}]().
			Shards(4).
			WheelSize(10).
			OnEvict(func(key int, _ struct{}, reason EvictReason) {
				if reason == EvictExpired {
					firedAt[key].Store(time.Since(start).Milliseconds())
				}
			}).
			Build()
		defer c.Close()

		for i, ttl := range ttls {
			c.WithTTL(ttl).Set(i, struct{}{})
		}

		time.Sleep(13 * time.Second)
		synctest.Wait()

		for i, ttl := range ttls {
			wantMs := ttl.Milliseconds()
			gotMs := firedAt[i].Load()
			if gotMs < wantMs || gotMs-wantMs > 5 {
				t.Fatalf("ttl %v: fired at %dms, want [%dms, %dms]", ttl, gotMs, wantMs, wantMs+5)
			}
		}
	})
}

func TestBurstShortTTLsCoalescedWithin5ms(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const count = 200
		start := time.Now()
		firedAt := make([]atomic.Int64, count)

		c := NewBuilder[int, struct{}]().
			Shards(8).
			WheelSize(16).
			OnEvict(func(key int, _ struct{}, reason EvictReason) {
				if reason == EvictExpired {
					firedAt[key].Store(time.Since(start).Milliseconds())
				}
			}).
			Build()
		defer c.Close()

		for i := range count {
			ttl := time.Duration(i+1) * time.Millisecond
			c.WithTTL(ttl).Set(i, struct{}{})
		}

		time.Sleep(250 * time.Millisecond)
		synctest.Wait()

		for i := range count {
			wantMs := int64(i + 1)
			gotMs := firedAt[i].Load()
			if gotMs < wantMs || gotMs-wantMs > 5 {
				t.Fatalf("item %d (ttl=%dms): fired at %dms, want [%dms, %dms]", i, wantMs, gotMs, wantMs, wantMs+5)
			}
		}
	})
}

func TestIdleTickPreSortsOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 60s wheel window.
		c := NewBuilder[string, string]().Shards(1).WheelSize(60).Build()
		defer c.Close()

		// Add unsorted long-TTL entries (> 60s) into overflow.
		c.WithTTL(3*time.Hour).Set("long3", "3")
		c.WithTTL(1*time.Hour).Set("long1", "1")
		c.WithTTL(2*time.Hour).Set("long2", "2")

		s := &c.shards[0]
		s.mu.RLock()
		initiallySorted := s.wheel.overflowSorted
		s.mu.RUnlock()
		if initiallySorted {
			t.Fatal("expected overflowSorted=false immediately after inserting long-TTL entries")
		}

		// Advance 35 idle ticks (well before the 60s wheel revolution).
		time.Sleep(35 * time.Second)
		synctest.Wait()

		s.mu.RLock()
		sortedBeforeRev := s.wheel.overflowSorted
		s.mu.RUnlock()
		if !sortedBeforeRev {
			t.Fatal("expected idle wheel tick to pre-sort overflow before revolution")
		}
	})
}

func TestTimeWheelProactiveExpiration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, int]().Shards(1).WheelSize(10).Build()
		defer c.Close()

		c.WithTTL(3*time.Second).Set("short", 100)
		if v, ok := c.Get("short"); !ok || v != 100 {
			t.Fatalf("Get(short) = (%d, %v), want (100, true)", v, ok)
		}

		time.Sleep(3010 * time.Millisecond)
		synctest.Wait()

		if got := c.Len(); got != 0 {
			t.Fatalf("Len() = %d, want 0 after expiration", got)
		}
		if _, ok := c.Get("short"); ok {
			t.Fatal("expected key to be expired")
		}
	})
}

func TestOverflowLazySortAndPromotion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 1-minute wheel window (60 slots x 1s).
		c := NewBuilder[string, string]().Shards(1).WheelSize(60).Build()
		defer c.Close()

		// Insert long-TTL keys in unsorted order so they land in overflow.
		c.WithTTL(7*24*time.Hour).Set("week", "7d")
		c.WithTTL(2*time.Hour).Set("two_hours", "2h")
		c.WithTTL(90*time.Second).Set("ninety_sec", "90s")
		c.WithTTL(3*time.Minute).Set("three_min", "3m")

		if got := c.Len(); got != 4 {
			t.Fatalf("Len() = %d, want 4", got)
		}

		// Advance 95 seconds: "ninety_sec" should be promoted at 60s and expired at 90s.
		time.Sleep(95 * time.Second)
		synctest.Wait()

		if _, ok := c.Get("ninety_sec"); ok {
			t.Fatal("expected ninety_sec to expire")
		}
		if v, ok := c.Get("three_min"); !ok || v != "3m" {
			t.Fatalf("expected three_min to be alive, got (%q, %v)", v, ok)
		}

		// Advance past 2 hours (already at 95s, sleep 2h).
		time.Sleep(2 * time.Hour)
		synctest.Wait()

		if _, ok := c.Get("three_min"); ok {
			t.Fatal("expected three_min to expire")
		}
		if _, ok := c.Get("two_hours"); ok {
			t.Fatal("expected two_hours to expire")
		}
		if v, ok := c.Get("week"); !ok || v != "7d" {
			t.Fatalf("expected week to still be alive, got (%q, %v)", v, ok)
		}

		// Advance past 7 days total.
		time.Sleep(7 * 24 * time.Hour)
		synctest.Wait()

		if got := c.Len(); got != 0 {
			t.Fatalf("Len() after 7d = %d, want 0", got)
		}
	})
}

func TestOverwriteZombieDoesNotDeleteNewValue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, string]().Shards(1).WheelSize(16).Build()
		defer c.Close()

		c.WithTTL(2*time.Second).Set("k", "v1")
		time.Sleep(time.Second)
		synctest.Wait()

		// Overwrite with a longer TTL before v1 expires.
		c.WithTTL(10*time.Second).Set("k", "v2")

		// Advance past v1's original expiration (2s).
		time.Sleep(3 * time.Second)
		synctest.Wait()

		if v, ok := c.Get("k"); !ok || v != "v2" {
			t.Fatalf("Get(k) = (%q, %v), want (v2, true)", v, ok)
		}

		// Advance past v2's expiration.
		time.Sleep(9 * time.Second)
		synctest.Wait()

		if _, ok := c.Get("k"); ok {
			t.Fatal("expected v2 to expire")
		}
	})
}

func TestOverflowZombieCompaction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, int]().Shards(1).WheelSize(10).Build()
		defer c.Close()

		// Repeatedly overwrite the same key with a long TTL (goes to overflow).
		longTTL := c.WithTTL(time.Hour)
		for i := range 200 {
			longTTL.Set("hot", i)
		}
		if v, ok := c.Get("hot"); !ok || v != 199 {
			t.Fatalf("Get(hot) = (%d, %v), want (199, true)", v, ok)
		}
		if got := c.Len(); got != 1 {
			t.Fatalf("Len() = %d, want 1", got)
		}
		// Advance past 1h and ensure clean expiration.
		time.Sleep(time.Hour + 2*time.Second)
		synctest.Wait()
		if got := c.Len(); got != 0 {
			t.Fatalf("Len() = %d, want 0", got)
		}
	})
}

func TestGetWithTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, string]().Shards(1).DefaultTTL(NoTTL).Build()
		defer c.Close()

		c.Set("perm", "forever")
		c.WithTTL(10*time.Second).Set("temp", "ephemeral")

		v, ttl, ok := c.GetWithTTL("perm")
		if !ok || v != "forever" || ttl != NoTTL {
			t.Fatalf("GetWithTTL(perm) = (%q, %v, %v), want (forever, NoTTL, true)", v, ttl, ok)
		}

		time.Sleep(3 * time.Second)
		synctest.Wait()

		v, ttl, ok = c.GetWithTTL("temp")
		if !ok || v != "ephemeral" {
			t.Fatalf("GetWithTTL(temp) = (%q, %v, %v), want ok=true", v, ttl, ok)
		}
		if ttl < 6*time.Second || ttl > 8*time.Second {
			t.Fatalf("unexpected remaining TTL: %v (want ~7s)", ttl)
		}
	})
}

func TestMaxEntriesEviction(t *testing.T) {
	c := NewBuilder[int, int]().Shards(1).MaxEntries(10).DefaultTTL(time.Minute).Build()
	defer c.Close()

	for i := range 50 {
		c.Set(i, i*10)
	}
	if got := c.Len(); got > 10 {
		t.Fatalf("Len() = %d, want <= 10", got)
	}
}

func TestAllIterator(t *testing.T) {
	c := NewBuilder[string, int]().Shards(4).DefaultTTL(time.Minute).Build()
	defer c.Close()

	want := map[string]int{
		"a": 1,
		"b": 2,
		"c": 3,
		"d": 4,
	}
	for k, v := range want {
		c.Set(k, v)
	}

	got := maps.Collect(c.All())
	if !maps.Equal(got, want) {
		t.Fatalf("All() = %v, want %v", got, want)
	}

	// Early break must not deadlock or leak.
	count := 0
	for range c.All() {
		count++
		if count == 2 {
			break
		}
	}
	if count != 2 {
		t.Fatalf("early break count = %d, want 2", count)
	}
}

func TestCloseIdempotentAndSafe(t *testing.T) {
	c := NewBuilder[string, int]().Shards(8).DefaultTTL(100 * time.Millisecond).Build()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 200 {
				k := fmt.Sprintf("k-%d-%d", g, i)
				c.Set(k, i)
				c.Get(k)
				if i%10 == 0 {
					c.Delete(k)
				}
			}
		})
	}

	time.Sleep(2 * time.Millisecond)
	c.Close()
	c.Close() // idempotent

	wg.Wait()

	// Post-close operations must be safe no-ops.
	c.Set("after", 1)
	if _, ok := c.Get("after"); ok {
		t.Fatal("expected Get after Close to return false")
	}
	if got := c.Len(); got != 0 {
		t.Fatalf("Len() after Close = %d, want 0", got)
	}
}

func TestConcurrentReadWrite(t *testing.T) {
	c := NewBuilder[int, int]().Shards(16).DefaultTTL(time.Minute).Build()
	defer c.Close()

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 500 {
				key := g*1000 + i
				c.Set(key, i)
				v, ok := c.Get(key)
				if !ok || v != i {
					t.Errorf("Read-your-own-write failed for key %d: got (%d, %v)", key, v, ok)
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestSameTickOverwriteReusesWheelSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, int]().Shards(1).WheelSize(60).DefaultTTL(10 * time.Second).Build()
		defer c.Close()

		for i := range 1000 {
			c.Set("hot", i)
		}

		// All 1000 overwrites in the same 1s bucket should reuse a single wheel slot entry.
		s := &c.shards[0]
		s.mu.RLock()
		totalWheelItems := 0
		for _, slot := range s.wheel.slots {
			totalWheelItems += len(slot)
		}
		s.mu.RUnlock()

		if totalWheelItems != 1 {
			t.Fatalf("totalWheelItems = %d, want 1", totalWheelItems)
		}
		if v, ok := c.Get("hot"); !ok || v != 999 {
			t.Fatalf("Get(hot) = (%d, %v), want (999, true)", v, ok)
		}

		time.Sleep(10010 * time.Millisecond)
		synctest.Wait()
		if _, ok := c.Get("hot"); ok {
			t.Fatal("expected hot key to expire after TTL")
		}
	})
}

func TestSetIfInsertIfAbsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, string]().Shards(1).WheelSize(16).Build()
		defer c.Close()

		ifAbsent := func(_ string, exists bool) bool { return !exists }

		if !c.WithTTL(time.Second).SetIf("msg:1", "first", ifAbsent) {
			t.Fatal("expected first SetIf to succeed")
		}
		if c.WithTTL(time.Second).SetIf("msg:1", "second", ifAbsent) {
			t.Fatal("expected duplicate SetIf to fail while live")
		}
		if v, ok := c.Get("msg:1"); !ok || v != "first" {
			t.Fatalf("Get(msg:1) = (%q, %v), want (first, true)", v, ok)
		}

		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()

		if !c.WithTTL(5*time.Second).SetIf("msg:1", "second", ifAbsent) {
			t.Fatal("expected SetIf to succeed after expiration")
		}
		if v, ok := c.Get("msg:1"); !ok || v != "second" {
			t.Fatalf("Get(msg:1) = (%q, %v), want (second, true)", v, ok)
		}
	})
}

func TestTouch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, string]().Shards(1).WheelSize(60).Build()
		defer c.Close()

		if c.WithTTL(time.Minute).Touch("missing") {
			t.Fatal("expected WithTTL().Touch on missing key to return false")
		}

		c.WithTTL(3*time.Second).Set("sess:1", "online")
		time.Sleep(2 * time.Second)
		synctest.Wait()

		// Renew TTL to 10s before original 3s expiration.
		if !c.WithTTL(10 * time.Second).Touch("sess:1") {
			t.Fatal("expected WithTTL().Touch on live key to succeed")
		}

		time.Sleep(3 * time.Second)
		synctest.Wait()
		if v, ok := c.Get("sess:1"); !ok || v != "online" {
			t.Fatalf("expected renewed key to stay alive, got (%q, %v)", v, ok)
		}

		// WithTTL(NoTTL).Touch removes expiration.
		if !c.WithTTL(NoTTL).Touch("sess:1") {
			t.Fatal("expected WithTTL(NoTTL).Touch to succeed")
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if v, ttl, ok := c.GetWithTTL("sess:1"); !ok || v != "online" || ttl != NoTTL {
			t.Fatalf("GetWithTTL(sess:1) = (%q, %v, %v), want (online, NoTTL, true)", v, ttl, ok)
		}

		// WithTTL(0).Touch expires (deletes) the key immediately.
		if !c.WithTTL(0).Touch("sess:1") {
			t.Fatal("expected WithTTL(0).Touch on live key to return true")
		}
		if _, ok := c.Get("sess:1"); ok {
			t.Fatal("expected key to be deleted after WithTTL(0).Touch")
		}
	})
}

func TestZeroAndNegativeTTLImmediateExpire(t *testing.T) {
	c := NewBuilder[string, string]().Shards(4).Build()
	defer c.Close()

	// 0 and negative TTLs other than NoTTL (-1) must not store entries.
	c.WithTTL(0).Set("zero", "v")
	c.WithTTL(-5*time.Second).Set("past", "v")
	if c.Has("zero") || c.Has("past") {
		t.Fatal("expected 0 and -5s TTL entries to not be stored")
	}

	// Overwriting an existing key with ttl=0 deletes it immediately.
	c.WithTTL(time.Minute).Set("live", "v1")
	c.WithTTL(0).Set("live", "v2")
	if c.Has("live") {
		t.Fatal("expected WithTTL(0).Set to delete existing key")
	}

	// WithTTL(0).SetIf must return false without calling pred or deleting an existing live key.
	predCalled := false
	failIfCalled := func(_ string, _ bool) bool {
		predCalled = true
		return true
	}
	if c.WithTTL(0).SetIf("nx-zero", "v", failIfCalled) {
		t.Fatal("expected WithTTL(0).SetIf to return false")
	}
	if c.WithTTL(-5*time.Second).SetIf("nx-neg", "v", failIfCalled) {
		t.Fatal("expected WithTTL(-5s).SetIf to return false")
	}
	c.WithTTL(time.Minute).Set("nx-live", "v1")
	if c.WithTTL(0).SetIf("nx-live", "v2", failIfCalled) {
		t.Fatal("expected WithTTL(0).SetIf on live key to return false")
	}
	if predCalled {
		t.Fatal("expected pred not to be called for non-positive TTL != NoTTL")
	}
	if v, ok := c.Get("nx-live"); !ok || v != "v1" {
		t.Fatalf("expected nx-live to remain intact, got (%q, %v)", v, ok)
	}
}

func TestOverflowShrinkOnEmpty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[int, int]().Shards(1).WheelSize(10).DefaultTTL(time.Minute).Build()
		defer c.Close()

		for i := range 5000 {
			c.Set(i, i)
		}

		time.Sleep(70 * time.Second)
		synctest.Wait()

		s := &c.shards[0]
		s.mu.RLock()
		overflowLen := len(s.wheel.overflow)
		overflowCap := cap(s.wheel.overflow)
		s.mu.RUnlock()

		if overflowLen != 0 || overflowCap != 0 {
			t.Fatalf("overflow len=%d cap=%d, want 0 and 0 after shrink", overflowLen, overflowCap)
		}
	})
}

type trackedResource struct {
	name   string
	calls  atomic.Int32
	reason atomic.Int32
	gotKey atomic.Value
}

func (r *trackedResource) record(key any, reason EvictReason) {
	r.calls.Add(1)
	r.reason.Store(int32(reason))
	r.gotKey.Store(key)
}

func TestOnEvictReasons(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, *trackedResource]().
			Shards(1).
			WheelSize(60).
			MaxEntries(3).
			OnEvict(func(key string, res *trackedResource, reason EvictReason) {
				res.record(key, reason)
			}).
			Build()

		rReplaced := &trackedResource{name: "replaced"}
		rDeleted := &trackedResource{name: "deleted"}
		rExpired := &trackedResource{name: "expired"}
		rClosed := &trackedResource{name: "closed"}

		// 1. EvictReplaced
		oneMin := c.WithTTL(time.Minute)
		oneMin.Set("k1", rReplaced)
		oneMin.Set("k1", rDeleted)
		if rReplaced.calls.Load() != 1 || EvictReason(rReplaced.reason.Load()) != EvictReplaced || rReplaced.gotKey.Load() != "k1" {
			t.Fatalf("rReplaced: calls=%d reason=%v key=%v, want 1 replaced k1", rReplaced.calls.Load(), EvictReason(rReplaced.reason.Load()), rReplaced.gotKey.Load())
		}

		// 2. EvictDeleted
		c.Delete("k1")
		if rDeleted.calls.Load() != 1 || EvictReason(rDeleted.reason.Load()) != EvictDeleted || rDeleted.gotKey.Load() != "k1" {
			t.Fatalf("rDeleted: calls=%d reason=%v key=%v, want 1 deleted k1", rDeleted.calls.Load(), EvictReason(rDeleted.reason.Load()), rDeleted.gotKey.Load())
		}

		// 3. EvictExpired (proactive wheel tick)
		c.WithTTL(2*time.Second).Set("exp", rExpired)
		time.Sleep(2010 * time.Millisecond)
		synctest.Wait()
		if rExpired.calls.Load() != 1 || EvictReason(rExpired.reason.Load()) != EvictExpired || rExpired.gotKey.Load() != "exp" {
			t.Fatalf("rExpired: calls=%d reason=%v key=%v, want 1 expired exp", rExpired.calls.Load(), EvictReason(rExpired.reason.Load()), rExpired.gotKey.Load())
		}

		// 4. EvictCapacity (MaxEntries = 3)
		capItems := []*trackedResource{
			{name: "c1"}, {name: "c2"}, {name: "c3"}, {name: "c4"},
		}
		oneMin.Set("c1", capItems[0])
		oneMin.Set("c2", capItems[1])
		oneMin.Set("c3", capItems[2])
		oneMin.Set("c4", capItems[3])
		capEvicted := 0
		for _, item := range capItems {
			if item.calls.Load() == 1 && EvictReason(item.reason.Load()) == EvictCapacity && item.gotKey.Load() == item.name {
				capEvicted++
			}
		}
		if capEvicted != 1 {
			t.Fatalf("capEvicted = %d, want 1", capEvicted)
		}

		// 5. EvictClosed (drains remaining live entries on Close)
		c.Clear()
		c.WithTTL(NoTTL).Set("stay", rClosed)
		c.Close()
		if rClosed.calls.Load() != 1 || EvictReason(rClosed.reason.Load()) != EvictClosed || rClosed.gotKey.Load() != "stay" {
			t.Fatalf("rClosed: calls=%d reason=%v key=%v, want 1 closed stay", rClosed.calls.Load(), EvictReason(rClosed.reason.Load()), rClosed.gotKey.Load())
		}
		// Calling Close again must not double-evict.
		c.Close()
		if rClosed.calls.Load() != 1 {
			t.Fatalf("rClosed double-evicted: calls=%d", rClosed.calls.Load())
		}
	})
}

func TestOnEvictReentrantNoDeadlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c *Cache[string, *trackedResource]
		c = NewBuilder[string, *trackedResource]().
			Shards(1).
			WheelSize(16).
			OnEvict(func(key string, res *trackedResource, reason EvictReason) {
				res.record(key, reason)
				if reason == EvictExpired && key == "k" {
					// Re-enter Cache methods from inside OnEvict; must never deadlock.
					_ = c.Len()
					_, _ = c.Get("other")
					c.WithTTL(time.Minute).Set("reborn:"+key, &trackedResource{name: "reborn"})
				}
			}).
			Build()
		defer c.Close()

		res := &trackedResource{name: "reentrant"}
		c.WithTTL(1500*time.Millisecond).Set("k", res)
		time.Sleep(1510 * time.Millisecond)
		synctest.Wait()

		if res.calls.Load() != 1 {
			t.Fatalf("res calls = %d, want 1", res.calls.Load())
		}
		if !c.Has("reborn:k") {
			t.Fatal("expected re-entrant Set inside OnEvict to succeed")
		}
	})
}

func TestTakeTransfersOwnershipWithoutOnEvict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, *trackedResource]().
			Shards(1).
			WheelSize(16).
			OnEvict(func(key string, res *trackedResource, reason EvictReason) {
				res.record(key, reason)
			}).
			Build()
		defer c.Close()

		live := &trackedResource{name: "live"}
		c.WithTTL(time.Minute).Set("live", live)

		got, ok := c.Take("live")
		if !ok || got != live {
			t.Fatalf("Take(live) = (%v, %v), want (%v, true)", got, ok, live)
		}
		if live.calls.Load() != 0 {
			t.Fatalf("Take must not invoke OnEvict, got %d calls", live.calls.Load())
		}
		if c.Has("live") {
			t.Fatal("expected key to be removed after Take")
		}
		if _, ok := c.Take("live"); ok {
			t.Fatal("expected second Take to return false")
		}

		// Test shard.take on a lazily expired entry directly (before background tick).
		var s shard[string, *trackedResource]
		s.init(time.Now(), defaultConfig(), 0, func(k string, v *trackedResource, r EvictReason) {
			v.record(k, r)
		}, nil)
		expired := &trackedResource{name: "expired"}
		s.set("exp", expired, time.Second)
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()

		if got, ok := s.take("exp"); ok || got != nil {
			t.Fatalf("take(exp) = (%v, %v), want (nil, false)", got, ok)
		}
		if expired.calls.Load() != 1 || EvictReason(expired.reason.Load()) != EvictExpired || expired.gotKey.Load() != "exp" {
			t.Fatalf("expired take: calls=%d reason=%v key=%v, want 1 expired exp", expired.calls.Load(), EvictReason(expired.reason.Load()), expired.gotKey.Load())
		}
	})
}

func TestConcurrentClosePreventsOrphanEntries(t *testing.T) {
	c := NewBuilder[int, *trackedResource]().
		Shards(8).
		DefaultTTL(time.Minute).
		OnEvict(func(key int, res *trackedResource, reason EvictReason) {
			res.record(key, reason)
		}).
		Build()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 500 {
				c.Set(g*1000+i, &trackedResource{})
			}
		})
	}
	time.Sleep(time.Millisecond)
	c.Close()
	wg.Wait()

	// No shard may retain entries after Close + in-flight Sets complete.
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		n := len(s.items)
		s.mu.RUnlock()
		if n != 0 {
			t.Fatalf("shard %d retained %d orphan entries after Close", i, n)
		}
	}
}

func TestSameSubSlotOverwriteReusesVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, int]().Shards(1).WheelSize(16).Build()
		defer c.Close()

		for i := range 1000 {
			c.WithTTL(50*time.Millisecond).Set("fast", i)
		}

		s := &c.shards[0]
		s.mu.RLock()
		totalSubItems := 0
		for i := range s.wheel.subSlots {
			totalSubItems += len(s.wheel.subSlots[i])
		}
		s.mu.RUnlock()

		if totalSubItems != 1 {
			t.Fatalf("totalSubItems = %d, want 1", totalSubItems)
		}
		if v, ok := c.Get("fast"); !ok || v != 999 {
			t.Fatalf("Get(fast) = (%d, %v), want (999, true)", v, ok)
		}

		time.Sleep(55 * time.Millisecond)
		synctest.Wait()
		if _, ok := c.Get("fast"); ok {
			t.Fatal("expected fast key to expire within 5ms")
		}
	})
}

func TestOffLockOverflowSortMergeAndClear(t *testing.T) {
	// Verify takeOverflowForSort / returnSortedOverflow merge concurrent appends
	// and discard stale batches if reset (Clear) happened mid-sort.
	w := newTimeWheel[string](10, fixedTickMs, 0)
	w.addClassified("a", 1, 50_000, 50, tierOverflow)
	w.addClassified("b", 2, 20_000, 20, tierOverflow)
	w.addClassified("c", 3, 40_000, 40, tierOverflow)

	batch, gen := w.takeOverflowForSort()
	// Simulate concurrent Set appending while batch is sorted off-lock.
	w.addClassified("d", 4, 30_000, 30, tierOverflow)
	w.returnSortedOverflow(batch, gen)

	if len(w.overflow) != 4 {
		t.Fatalf("overflow len = %d, want 4 after merge", len(w.overflow))
	}
	if w.overflowSorted {
		t.Fatal("expected overflowSorted=false when concurrent appends occurred during sort")
	}

	// Simulate Clear() while another sort batch is in flight.
	batch2, gen2 := w.takeOverflowForSort()
	w.reset(1000)
	w.returnSortedOverflow(batch2, gen2)
	if len(w.overflow) != 0 {
		t.Fatalf("overflow len = %d, want 0 after stale batch discarded by reset", len(w.overflow))
	}
}

func TestEvictWorkersBurstAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const total = 1000
		var expiredCount atomic.Int32
		var secondFired atomic.Bool

		c := NewBuilder[int, struct{}]().
			Shards(4).
			WheelSize(16).
			EvictWorkers(4).
			OnEvict(func(key int, _ struct{}, reason EvictReason) {
				if reason != EvictExpired {
					return
				}
				if key == total+1 {
					secondFired.Store(true)
					return
				}
				time.Sleep(time.Millisecond)
				expiredCount.Add(1)
			}).
			Build()

		burstTTL := c.WithTTL(50 * time.Millisecond)
		for i := range total {
			burstTTL.Set(i, struct{}{})
		}

		// A later key at 70ms must still be expired out of the cache on time by
		// tickLoop (<= 75ms) even while workers are busy running the 1000 slow
		// callbacks from the 50ms burst.
		c.WithTTL(70*time.Millisecond).Set(total+1, struct{}{})

		// At t=75ms: tickLoop must NOT have been blocked by the 1000x1ms callbacks
		// (which take ~250ms across 4 workers), so key total+1 is already evicted.
		time.Sleep(75 * time.Millisecond)
		synctest.Wait()
		if c.Has(total + 1) {
			t.Fatal("expected tickLoop to expire key total+1 by 75ms without being blocked by workers")
		}

		// Wait for all 4 workers to finish the 1000x1ms burst (~250ms total, 4x faster than serial 1000ms).
		time.Sleep(350 * time.Millisecond)
		synctest.Wait()
		c.Close()

		if got := expiredCount.Load(); got != total {
			t.Fatalf("expiredCount = %d, want %d", got, total)
		}
		if !secondFired.Load() {
			t.Fatal("expected second task callback to have executed before Close returned")
		}
	})
}

func TestLazyWheelSlotsAndPhaseLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var expiredAt atomic.Int64
		var c *Cache[string, int]
		c = NewBuilder[string, int]().
			Shards(1).
			WheelSize(5).
			OnEvict(func(key string, _ int, reason EvictReason) {
				if reason == EvictExpired {
					expiredAt.Store(nowMs(c.epoch))
				}
			}).
			Build()
		defer c.Close()

		s := &c.shards[0]

		// 1. Pure NoTTL cache: slots and subSlots stay nil and hasTimed stays false.
		c.WithTTL(NoTTL).Set("forever", 1)
		s.mu.RLock()
		if s.wheel.slots != nil || s.wheel.subSlots != nil || s.hasTimed.Load() {
			s.mu.RUnlock()
			t.Fatal("expected slots=nil, subSlots=nil, and hasTimed=false for NoTTL-only shard")
		}
		s.mu.RUnlock()

		// Advance 2.5s (mid-second offset) while idle, then schedule a 1200ms entry.
		// Phase-locked syncTick must keep 1s buckets aligned to tickLoop so expiration
		// still lands within <= 5ms of 3700ms (not delayed to 4000ms).
		time.Sleep(2500 * time.Millisecond)
		synctest.Wait()

		c.WithTTL(1200*time.Millisecond).Set("mid-second", 2)
		s.mu.RLock()
		if len(s.wheel.slots) != 5 || s.wheel.subSlots != nil || !s.hasTimed.Load() {
			s.mu.RUnlock()
			t.Fatalf("expected lazy slots len=5, subSlots=nil, hasTimed=true; got slots=%d subSlots=%v hasTimed=%v", len(s.wheel.slots), s.wheel.subSlots != nil, s.hasTimed.Load())
		}
		s.mu.RUnlock()

		time.Sleep(1205 * time.Millisecond)
		synctest.Wait()
		if c.Has("mid-second") {
			t.Fatal("expected mid-second entry to expire within 5ms")
		}
		if got := expiredAt.Load(); got < 3700 || got > 3705 {
			t.Fatalf("mid-second expired at %dms, want within [3700, 3705]ms", got)
		}
		s.mu.RLock()
		if len(s.wheel.subSlots) != subWheelSlots {
			s.mu.RUnlock()
			t.Fatalf("expected subSlots len=%d after 1s->sub promotion, got %d", subWheelSlots, len(s.wheel.subSlots))
		}
		s.mu.RUnlock()

		// 2. After Clear, the 1s slots array is freed, and sub-second-only
		// workloads still expire accurately at a mid-second offset.
		c.Clear()
		s.mu.RLock()
		if s.wheel.slots != nil || s.hasTimed.Load() {
			s.mu.RUnlock()
			t.Fatal("expected slots=nil and hasTimed=false after Clear")
		}
		s.mu.RUnlock()
		c.WithTTL(80*time.Millisecond).Set("sub-only", 3)
		time.Sleep(85 * time.Millisecond)
		synctest.Wait()
		if c.Has("sub-only") {
			t.Fatal("expected sub-only key to expire after Clear")
		}
	})
}

func TestLazySlotsOverflowPromotion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, int]().Shards(1).WheelSize(4).Build()
		defer c.Close()

		// Insert only an overflow entry (> 4s): slots and subSlots remain nil until promotion.
		c.WithTTL(7*time.Second).Set("far", 1)
		s := &c.shards[0]
		s.mu.RLock()
		if s.wheel.slots != nil || s.wheel.subSlots != nil {
			s.mu.RUnlock()
			t.Fatal("expected slots and subSlots to stay nil when only overflow entries exist")
		}
		s.mu.RUnlock()

		// After revolution at 4s, overflow promotes into lazily-allocated slots,
		// and entry expires at 7s.
		time.Sleep(7010 * time.Millisecond)
		synctest.Wait()
		if c.Has("far") {
			t.Fatal("expected overflow-promoted entry to expire at 7s")
		}
		s.mu.RLock()
		if len(s.wheel.slots) != 4 {
			s.mu.RUnlock()
			t.Fatalf("expected slots len=4 after overflow promotion, got %d", len(s.wheel.slots))
		}
		s.mu.RUnlock()
	})
}

func TestNoTTLOverwriteAndSetIfLazyClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reasons []EvictReason
		var mu sync.Mutex
		c := NewBuilder[string, int]().
			Shards(1).
			WheelSize(16).
			OnEvict(func(_ string, _ int, r EvictReason) {
				mu.Lock()
				reasons = append(reasons, r)
				mu.Unlock()
			}).
			Build()
		defer c.Close()

		ifAbsent := func(_ int, exists bool) bool { return !exists }

		// Overwrite a live TTL entry with NoTTL -> EvictReplaced.
		c.WithTTL(5*time.Second).Set("k", 1)
		c.WithTTL(NoTTL).Set("k", 2)

		// SetIf insert-if-absent with NoTTL on a live NoTTL key -> false.
		if c.WithTTL(NoTTL).SetIf("k", 3, ifAbsent) {
			t.Fatal("expected WithTTL(NoTTL).SetIf on live key to fail")
		}

		// SetIf with NoTTL on a lazily expired entry directly on shard -> EvictExpired.
		var s shard[string, int]
		s.init(time.Now(), defaultConfig(), 0, func(_ string, _ int, r EvictReason) {
			mu.Lock()
			reasons = append(reasons, r)
			mu.Unlock()
		}, nil)
		s.set("exp", 10, time.Second)
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()

		if !s.setIf("exp", 20, NoTTL, ifAbsent) {
			t.Fatal("expected setIf(NoTTL) on lazily expired entry to succeed")
		}
		s.set("exp2", 30, time.Second)
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		s.set("exp2", 40, NoTTL)

		// Touch with NoTTL and 0 on lazily expired entries must report false and fire EvictExpired.
		s.set("exp3", 50, time.Second)
		s.set("exp4", 60, time.Second)
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		if s.touch("exp3", NoTTL) {
			t.Fatal("expected touch(NoTTL) on lazily expired entry to return false")
		}
		if s.touch("exp4", 0) {
			t.Fatal("expected touch(0) on lazily expired entry to return false")
		}
		// Touch with 0 on a live NoTTL entry must delete it and fire EvictDeleted.
		if !s.touch("exp2", 0) {
			t.Fatal("expected touch(0) on live NoTTL entry to return true")
		}

		mu.Lock()
		defer mu.Unlock()
		want := []EvictReason{EvictReplaced, EvictExpired, EvictExpired, EvictExpired, EvictExpired, EvictDeleted}
		if len(reasons) != len(want) {
			t.Fatalf("reasons = %v, want %v", reasons, want)
		}
		for i := range want {
			if reasons[i] != want[i] {
				t.Fatalf("reasons[%d] = %v, want %v (all=%v)", i, reasons[i], want[i], reasons)
			}
		}
	})
}

func TestMainWheelSlotBufferReleasedOnDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[int, int]().Shards(1).WheelSize(10).Build()
		defer c.Close()

		twoSec := c.WithTTL(2 * time.Second)
		for i := range 200 {
			twoSec.Set(i, i)
		}

		time.Sleep(2100 * time.Millisecond)
		synctest.Wait()

		s := &c.shards[0]
		s.mu.RLock()
		for i, slot := range s.wheel.slots {
			if slot != nil {
				s.mu.RUnlock()
				t.Fatalf("slot[%d] not released after drain: len=%d cap=%d", i, len(slot), cap(slot))
			}
		}
		s.mu.RUnlock()
	})
}

func TestOnEvictPanicIsolationTimerWorkersAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 1. Synchronous timer callbacks isolate panics per entry and keep tickLoop alive.
		var okExpired atomic.Int32
		c := NewBuilder[string, int]().
			Shards(1).
			WheelSize(16).
			OnEvict(func(key string, _ int, reason EvictReason) {
				if key == "boom" {
					panic("callback boom")
				}
				if reason == EvictExpired {
					okExpired.Add(1)
				}
			}).
			Build()

		c.WithTTL(40*time.Millisecond).Set("boom", 1)
		c.WithTTL(40*time.Millisecond).Set("ok1", 2)
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		// Subsequent expiration must still fire (tickLoop survived the panic).
		c.WithTTL(40*time.Millisecond).Set("ok2", 3)
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		if got := okExpired.Load(); got != 2 {
			t.Fatalf("sync okExpired = %d, want 2", got)
		}

		// Ordinary mutations must propagate panics to the caller.
		c.WithTTL(NoTTL).Set("boom", 4)
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected Delete callback panic to propagate to caller")
				}
			}()
			c.Delete("boom")
		}()

		// Close must isolate panics per entry and still notify all remaining entries across shards.
		var closedCount atomic.Int32
		cClose := NewBuilder[int, int]().
			Shards(4).
			OnEvict(func(key int, _ int, reason EvictReason) {
				if key%2 == 0 {
					panic("close boom")
				}
				if reason == EvictClosed {
					closedCount.Add(1)
				}
			}).
			Build()
		permClose := cClose.WithTTL(NoTTL)
		for i := range 20 {
			permClose.Set(i, i)
		}
		cClose.Close()
		if got := closedCount.Load(); got != 10 {
			t.Fatalf("closedCount = %d, want 10", got)
		}
		c.Close()

		// 2. Worker-pool timer callbacks isolate panics per entry without crashing workers.
		var workerOK atomic.Int32
		cWorkers := NewBuilder[int, int]().
			Shards(2).
			WheelSize(16).
			EvictWorkers(2).
			OnEvict(func(key int, _ int, reason EvictReason) {
				if key%5 == 0 {
					panic("worker boom")
				}
				if reason == EvictExpired {
					workerOK.Add(1)
				}
			}).
			Build()
		fastWorkers := cWorkers.WithTTL(40 * time.Millisecond)
		for i := range 50 {
			fastWorkers.Set(i, i)
		}
		time.Sleep(60 * time.Millisecond)
		synctest.Wait()
		cWorkers.Close()

		if got := workerOK.Load(); got != 40 {
			t.Fatalf("workerOK = %d, want 40", got)
		}
	})
}

func TestNotifyEarlyPruning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var lastNotify int64
		var s shard[string, int]
		s.init(time.Now(), defaultConfig(), 0, nil, func(fireMs int64) {
			lastNotify = fireMs
		})

		setCapture := func(k string, v int, ttl time.Duration) int64 {
			lastNotify = 0
			s.set(k, v, ttl)
			return lastNotify
		}

		// First sub-second insert sets nextEarlyMs and triggers notifyEarly.
		first := setCapture("a", 1, 100*time.Millisecond)
		if first == 0 {
			t.Fatal("expected first sub-second insert to trigger notifyEarly")
		}

		// Later or equal sub-second inserts must be pruned.
		if got := setCapture("b", 2, 200*time.Millisecond); got != 0 {
			t.Fatalf("expected 200ms insert to be pruned, got notify %d", got)
		}
		if got := setCapture("c", 3, 100*time.Millisecond); got != 0 {
			t.Fatalf("expected equal 100ms insert to be pruned, got notify %d", got)
		}

		// Strictly earlier insert tightens nextEarlyMs and triggers notifyEarly.
		tighter := setCapture("d", 4, 20*time.Millisecond)
		if tighter == 0 || tighter >= first {
			t.Fatalf("expected tighter notify in (0, %d), got %d", first, tighter)
		}

		// Subsequent looser insert is pruned again.
		if got := setCapture("e", 5, 50*time.Millisecond); got != 0 {
			t.Fatalf("expected 50ms insert to be pruned after 20ms, got notify %d", got)
		}
	})
}

func TestEarlyWakeupRunsBeforeOldValueOnEvict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var order []string
		var s shard[string, int]
		s.init(
			time.Now(),
			defaultConfig(),
			1,
			func(_ string, _ int, reason EvictReason) {
				order = append(order, "evict:"+reason.String())
			},
			func(_ int64) {
				order = append(order, "notify")
			},
		)

		// 1. Set overwriting NoTTL with 100ms TTL -> notify before EvictReplaced.
		s.set("k", 1, NoTTL)
		s.set("k", 2, 100*time.Millisecond)
		if !slices.Equal(order, []string{"notify", "evict:replaced"}) {
			t.Fatalf("overwrite order = %v, want [notify evict:replaced]", order)
		}
		order = order[:0]

		// 2. Set triggering capacity eviction with tighter 50ms TTL -> notify before EvictCapacity.
		s.set("k2", 3, 50*time.Millisecond)
		if !slices.Equal(order, []string{"notify", "evict:capacity"}) {
			t.Fatalf("capacity order = %v, want [notify evict:capacity]", order)
		}

		// 3. SetIf triggering capacity eviction on a NoTTL victim with 20ms TTL -> notify before EvictCapacity.
		s.clear(EvictDeleted)
		order = order[:0]
		s.set("k3", 4, NoTTL)
		if !s.setIf("k4", 5, 20*time.Millisecond, func(_ int, exists bool) bool { return !exists }) {
			t.Fatal("expected setIf to succeed")
		}
		if !slices.Equal(order, []string{"notify", "evict:capacity"}) {
			t.Fatalf("setIf capacity order = %v, want [notify evict:capacity]", order)
		}
	})
}

func TestSlowOrPanickingReplaceCallbackDoesNotDelayEarlyWakeup(t *testing.T) {
	// 1. Slow EvictReplaced callback (100ms sleep) must not delay the 20ms expiration wakeup.
	synctest.Test(t, func(t *testing.T) {
		type firedEvent struct {
			key string
			at  int64
		}
		expiredCh := make(chan firedEvent, 4)
		var c *Cache[string, int]
		c = NewBuilder[string, int]().
			Shards(1).
			EvictWorkers(1).
			OnEvict(func(key string, _ int, reason EvictReason) {
				switch reason {
				case EvictReplaced:
					time.Sleep(100 * time.Millisecond)
				case EvictExpired:
					expiredCh <- firedEvent{key: key, at: nowMs(c.epoch)}
				}
			}).
			Build()
		defer c.Close()

		c.WithTTL(NoTTL).Set("k", 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			c.WithTTL(20*time.Millisecond).Set("k", 2)
		})

		time.Sleep(25 * time.Millisecond)
		synctest.Wait()

		select {
		case ev := <-expiredCh:
			if ev.key != "k" || ev.at < 20 || ev.at > 25 {
				t.Fatalf("expired event = %+v, want key=k at [20..25]ms", ev)
			}
		default:
			t.Fatal("expected 20ms task to expire by 25ms without waiting for 100ms EvictReplaced callback")
		}

		time.Sleep(100 * time.Millisecond)
		wg.Wait()
	})

	// 2. Panicking EvictReplaced callback (recovered by caller) must not lose the
	// early wakeup for either the newly inserted 20ms key or a subsequent 50ms key.
	synctest.Test(t, func(t *testing.T) {
		type firedEvent struct {
			key string
			at  int64
		}
		expiredCh := make(chan firedEvent, 4)
		var c *Cache[string, int]
		c = NewBuilder[string, int]().
			Shards(1).
			EvictWorkers(1).
			OnEvict(func(key string, _ int, reason EvictReason) {
				switch reason {
				case EvictReplaced:
					panic("replaced callback boom")
				case EvictExpired:
					expiredCh <- firedEvent{key: key, at: nowMs(c.epoch)}
				}
			}).
			Build()
		defer c.Close()

		c.WithTTL(NoTTL).Set("k1", 1)
		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			c.WithTTL(20*time.Millisecond).Set("k1", 2)
		}()
		if !panicked {
			t.Fatal("expected EvictReplaced panic to propagate to caller")
		}

		c.WithTTL(50*time.Millisecond).Set("k2", 3)

		time.Sleep(55 * time.Millisecond)
		synctest.Wait()

		got := make(map[string]int64, 2)
		for range 2 {
			select {
			case ev := <-expiredCh:
				got[ev.key] = ev.at
			default:
				t.Fatalf("expected both k1 (20ms) and k2 (50ms) to expire by 55ms, only got %v", got)
			}
		}
		if got["k1"] < 20 || got["k1"] > 25 {
			t.Fatalf("k1 expired at %dms, want [20..25]ms", got["k1"])
		}
		if got["k2"] < 50 || got["k2"] > 55 {
			t.Fatalf("k2 expired at %dms, want [50..55]ms", got["k2"])
		}
	})
}

func TestCacheAndShard128BIsolation(t *testing.T) {
	var c Cache[int, int]
	wakeOff := unsafe.Offsetof(c.nextWakeupMs)
	for _, hot := range []struct {
		name string
		off  uintptr
	}{
		{"seed", unsafe.Offsetof(c.seed)},
		{"shards", unsafe.Offsetof(c.shards)},
		{"mask", unsafe.Offsetof(c.mask)},
		{"closed", unsafe.Offsetof(c.closed)},
	} {
		if wakeOff < hot.off+128 {
			t.Fatalf("Cache.%s (offset %d) within 128B of nextWakeupMs (offset %d)", hot.name, hot.off, wakeOff)
		}
	}

	var s shard[int, int]
	muOff := unsafe.Offsetof(s.mu)
	earlyOff := unsafe.Offsetof(s.nextEarlyMs)
	shardSize := unsafe.Sizeof(s)
	if earlyOff < muOff+128 {
		t.Fatalf("shard.mu (offset %d) within 128B of shard.nextEarlyMs (offset %d)", muOff, earlyOff)
	}
	if shardSize-earlyOff < 128 {
		t.Fatalf("shard.nextEarlyMs (offset %d) within 128B of next shard (size %d)", earlyOff, shardSize)
	}
}

func TestWheelToSubPromotionUpdatesFlagAndReusesSubSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, int]().Shards(1).WheelSize(16).Build()
		defer c.Close()

		// Lands in 1s wheel slot 1 (bucket 1).
		c.WithTTL(1250*time.Millisecond).Set("k", 0)
		s := &c.shards[0]
		s.mu.RLock()
		verBefore := s.items["k"].version
		s.mu.RUnlock()
		if (verBefore&inWheelFlag) == 0 || (verBefore&inSubWheelFlag) != 0 {
			t.Fatalf("expected inWheelFlag set before promotion, got %#x", verBefore)
		}

		// Advance 1s so the 1s wheel promotes "k" into the 5ms sub-wheel.
		time.Sleep(time.Second)
		synctest.Wait()

		s.mu.RLock()
		verPromoted := s.items["k"].version
		s.mu.RUnlock()
		if (verPromoted&inWheelFlag) != 0 || (verPromoted&inSubWheelFlag) == 0 {
			t.Fatalf("expected inSubWheelFlag set after promotion, got %#x", verPromoted)
		}
		if (verPromoted &^ versionFlagsMask) != (verBefore &^ versionFlagsMask) {
			t.Fatalf("expected sequence bits preserved on promotion: before=%#x after=%#x", verBefore, verPromoted)
		}

		// Repeated same-sub-slot overwrites & touches must reuse the promoted slot.
		subScope := c.WithTTL(250 * time.Millisecond)
		for i := 1; i <= 100; i++ {
			subScope.Set("k", i)
			if !subScope.Touch("k") {
				t.Fatalf("touch %d failed", i)
			}
		}
		s.mu.RLock()
		curVer := s.items["k"].version
		totalSubItems := 0
		for _, slot := range s.wheel.subSlots {
			totalSubItems += len(slot)
		}
		s.mu.RUnlock()
		if curVer != verPromoted {
			t.Fatalf("version changed from %#x to %#x on same-sub-slot reuse", verPromoted, curVer)
		}
		if totalSubItems != 1 {
			t.Fatalf("totalSubItems = %d, want 1 (zero zombie buildup after promotion)", totalSubItems)
		}

		time.Sleep(255 * time.Millisecond)
		synctest.Wait()
		if c.Has("k") || c.Len() != 0 {
			t.Fatalf("expected promoted key to expire, has=%v len=%d", c.Has("k"), c.Len())
		}
	})
}

func TestOverflowPromotionUpdatesFlagsReusesSlotsAndDropsZombies(t *testing.T) {
	// 1. Live overflow entry promoted to 1s wheel gets inWheelFlag and reuses its 1s slot.
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, int]().Shards(1).WheelSize(4).Build()
		defer c.Close()

		c.WithTTL(7*time.Second).Set("far", 0)
		s := &c.shards[0]
		s.mu.RLock()
		verOverflow := s.items["far"].version
		s.mu.RUnlock()
		if (verOverflow & versionFlagsMask) != 0 {
			t.Fatalf("expected no tier flags in overflow, got %#x", verOverflow)
		}

		// Advance to revolution at 4s: "far" promotes from overflow into 1s wheel slot.
		time.Sleep(4 * time.Second)
		synctest.Wait()

		s.mu.RLock()
		verWheel := s.items["far"].version
		s.mu.RUnlock()
		if (verWheel & inWheelFlag) == 0 {
			t.Fatalf("expected inWheelFlag after overflow->wheel promotion, got %#x", verWheel)
		}

		// Overwrite/touch within the same 1s bucket (3s remaining -> bucket 7) reuses slot.
		threeSec := c.WithTTL(3 * time.Second)
		for i := 1; i <= 50; i++ {
			threeSec.Set("far", i)
			if !threeSec.Touch("far") {
				t.Fatalf("touch %d failed", i)
			}
		}
		s.mu.RLock()
		curVer := s.items["far"].version
		totalWheelItems := 0
		for _, slot := range s.wheel.slots {
			totalWheelItems += len(slot)
		}
		s.mu.RUnlock()
		if curVer != verWheel || totalWheelItems != 1 {
			t.Fatalf("expected reused 1s slot (ver=%#x vs %#x, totalWheelItems=%d)", curVer, verWheel, totalWheelItems)
		}

		time.Sleep(3010 * time.Millisecond)
		synctest.Wait()
		if c.Has("far") || c.Len() != 0 {
			t.Fatalf("expected promoted overflow key to expire, has=%v len=%d", c.Has("far"), c.Len())
		}
	})

	// 2. Deleted zombie in overflow is dropped during promoteOverflow without allocating 1s slots.
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, int]().Shards(1).WheelSize(4).Build()
		defer c.Close()

		c.WithTTL(7*time.Second).Set("ghost", 1)
		c.Delete("ghost")

		time.Sleep(4 * time.Second)
		synctest.Wait()

		s := &c.shards[0]
		s.mu.RLock()
		defer s.mu.RUnlock()
		if len(s.wheel.overflow) != 0 {
			t.Fatalf("expected overflow empty after zombie promotion drop, got %d", len(s.wheel.overflow))
		}
		if s.wheel.slots != nil {
			t.Fatal("expected dead overflow zombie not to allocate 1s wheel slots")
		}
	})
}

func TestBusyShardPreSortsOverflowNearRevolution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, int]().Shards(1).WheelSize(20).Build()
		defer c.Close()

		// Unsorted overflow entries (> 20s).
		c.WithTTL(120*time.Second).Set("o3", 3)
		c.WithTTL(40*time.Second).Set("o1", 1)
		c.WithTTL(80*time.Second).Set("o2", 2)

		// Keep every single 1s tick busy (didWork == true) from t=1..15s.
		for sec := 1; sec <= 15; sec++ {
			c.WithTTL(time.Duration(sec)*time.Second).Set(fmt.Sprintf("busy-%d", sec), sec)
		}

		// Advance into the pre-revolution window (ticksUntilRev <= 10 at t=10s+).
		time.Sleep(12 * time.Second)
		synctest.Wait()

		s := &c.shards[0]
		s.mu.RLock()
		sorted := s.wheel.overflowSorted
		s.mu.RUnlock()
		if !sorted {
			t.Fatal("expected busy shard to pre-sort overflow off-lock inside pre-revolution window")
		}
	})
}

func TestTTLScopeReuseAndZeroValue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Zero-value TTLScope is a safe no-op for valid calls and still checks nil predicates.
		var zeroScope TTLScope[string, int]
		zeroScope.Set("k", 1)
		if zeroScope.SetIf("k", 1, func(_ int, _ bool) bool { return true }) {
			t.Fatal("expected zero TTLScope.SetIf to return false")
		}
		if zeroScope.Touch("k") {
			t.Fatal("expected zero TTLScope.Touch to return false")
		}
		if zeroScope.TouchIf("k", func(_ int) bool { return true }) {
			t.Fatal("expected zero TTLScope.TouchIf to return false")
		}
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected zero TTLScope.SetIf(nil) to panic")
				}
			}()
			zeroScope.SetIf("k", 1, nil)
		}()

		c := NewBuilder[string, int]().Shards(4).WheelSize(16).DefaultTTL(10 * time.Second).Build()
		defer c.Close()

		short := c.WithTTL(2 * time.Second)
		perm := c.WithTTL(NoTTL)

		// Copy and use scopes concurrently without mutating each other or default TTL.
		var wg sync.WaitGroup
		wg.Go(func() {
			shortCopy := short
			shortCopy.Set("short", 1)
		})
		wg.Go(func() {
			permCopy := perm
			permCopy.Set("perm", 2)
		})
		c.Set("default", 3)
		wg.Wait()

		time.Sleep(2500 * time.Millisecond)
		synctest.Wait()

		if c.Has("short") {
			t.Fatal("expected short scope entry to expire at 2s")
		}
		if v, ok := c.Get("default"); !ok || v != 3 {
			t.Fatalf("Get(default) = (%d, %v), want (3, true)", v, ok)
		}
		if v, ttl, ok := c.GetWithTTL("perm"); !ok || v != 2 || ttl != NoTTL {
			t.Fatalf("GetWithTTL(perm) = (%d, %v, %v), want (2, NoTTL, true)", v, ttl, ok)
		}
	})
}

func TestSetIfSemantics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type versioned struct {
			ver int
			val string
		}
		c := NewBuilder[string, versioned]().Shards(1).WheelSize(16).DefaultTTL(time.Minute).Build()
		defer c.Close()

		// Update-only on absent key fails.
		if c.SetIf("doc", versioned{ver: 1, val: "v1"}, func(_ versioned, exists bool) bool { return exists }) {
			t.Fatal("expected update-only SetIf on absent key to fail")
		}

		// Monotonic version guard: insert when absent or newer version.
		newer := func(next int) func(versioned, bool) bool {
			return func(old versioned, exists bool) bool {
				return !exists || old.ver < next
			}
		}
		if !c.SetIf("doc", versioned{ver: 2, val: "v2"}, newer(2)) {
			t.Fatal("expected initial SetIf to insert")
		}
		if c.SetIf("doc", versioned{ver: 1, val: "stale"}, newer(1)) {
			t.Fatal("expected stale version SetIf to be rejected")
		}
		if c.SetIf("doc", versioned{ver: 2, val: "dup"}, newer(2)) {
			t.Fatal("expected equal version SetIf to be rejected")
		}
		if !c.SetIf("doc", versioned{ver: 3, val: "v3"}, newer(3)) {
			t.Fatal("expected newer version SetIf to overwrite")
		}
		if got, ok := c.Get("doc"); !ok || got.ver != 3 || got.val != "v3" {
			t.Fatalf("Get(doc) = (%+v, %v), want ({3 v3}, true)", got, ok)
		}

		// Lazily expired entry on shard directly (before tick):
		// 1) pred receives (zero, false); when pred returns false, entry is eagerly deleted & EvictExpired fires.
		var events []EvictReason
		var s shard[string, int]
		s.init(time.Now(), defaultConfig(), 0, func(_ string, _ int, r EvictReason) {
			events = append(events, r)
		}, nil)
		s.set("stale-reject", 10, time.Second)
		s.set("stale-accept", 20, time.Second)
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()

		var sawOld int
		var sawExists bool
		if s.setIf("stale-reject", 99, time.Minute, func(old int, exists bool) bool {
			sawOld = old
			sawExists = exists
			return false
		}) {
			t.Fatal("expected SetIf returning false to not store")
		}
		if sawOld != 0 || sawExists {
			t.Fatalf("pred on lazily expired key saw (%d, %v), want (0, false)", sawOld, sawExists)
		}
		if _, ok := s.items["stale-reject"]; ok {
			t.Fatal("expected rejected lazily expired entry to be eagerly removed from shard map")
		}

		// 2) when pred returns true on lazily expired entry, new value is stored and EvictExpired (not EvictReplaced) fires.
		if !s.setIf("stale-accept", 77, time.Minute, func(old int, exists bool) bool {
			return !exists && old == 0
		}) {
			t.Fatal("expected SetIf accepting lazily expired key to succeed")
		}
		if v, _, ok := s.get("stale-accept"); !ok || v != 77 {
			t.Fatalf("s.get(stale-accept) = (%d, %v), want (77, true)", v, ok)
		}
		if !slices.Equal(events, []EvictReason{EvictExpired, EvictExpired}) {
			t.Fatalf("events = %v, want [expired expired]", events)
		}

		// Nil predicate panics; closed cache returns false without calling pred.
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected Cache.SetIf(nil) to panic")
				}
			}()
			c.SetIf("doc", versioned{}, nil)
		}()
		c.Close()
		called := false
		if c.SetIf("doc", versioned{}, func(_ versioned, _ bool) bool {
			called = true
			return true
		}) {
			t.Fatal("expected SetIf on closed cache to return false")
		}
		if called {
			t.Fatal("expected pred not to be called on closed cache")
		}
	})
}

func TestTouchIfSemantics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reasons []EvictReason
		var mu sync.Mutex
		c := NewBuilder[string, string]().
			Shards(1).
			WheelSize(60).
			DefaultTTL(10 * time.Second).
			OnEvict(func(_ string, _ string, r EvictReason) {
				mu.Lock()
				reasons = append(reasons, r)
				mu.Unlock()
			}).
			Build()
		defer c.Close()

		// Absent key must not invoke pred.
		called := false
		if c.TouchIf("missing", func(_ string) bool {
			called = true
			return true
		}) {
			t.Fatal("expected TouchIf on absent key to return false")
		}
		if called {
			t.Fatal("expected pred not to be called for absent key")
		}

		// Live key: mismatching pred preserves original 3s TTL.
		c.WithTTL(3*time.Second).Set("lock:1", "owner-A")
		time.Sleep(2 * time.Second)
		synctest.Wait()

		if c.TouchIf("lock:1", func(v string) bool { return v == "owner-B" }) {
			t.Fatal("expected TouchIf with wrong owner to return false")
		}
		// Matching pred renews to default 10s TTL (no OnEvict fired).
		if !c.TouchIf("lock:1", func(v string) bool { return v == "owner-A" }) {
			t.Fatal("expected TouchIf with matching owner to return true")
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if v, ok := c.Get("lock:1"); !ok || v != "owner-A" {
			t.Fatalf("expected renewed lock:1 to stay alive, got (%q, %v)", v, ok)
		}

		// Conditional delete via WithTTL(0).TouchIf: wrong owner keeps key, right owner deletes with EvictDeleted.
		if c.WithTTL(0).TouchIf("lock:1", func(v string) bool { return v == "owner-B" }) {
			t.Fatal("expected WithTTL(0).TouchIf with wrong owner to return false")
		}
		if !c.Has("lock:1") {
			t.Fatal("expected key to survive failed conditional delete")
		}
		if !c.WithTTL(0).TouchIf("lock:1", func(v string) bool { return v == "owner-A" }) {
			t.Fatal("expected WithTTL(0).TouchIf with matching owner to delete key")
		}
		if c.Has("lock:1") {
			t.Fatal("expected key to be deleted after matching WithTTL(0).TouchIf")
		}

		// Lazily expired key directly on shard: pred must NOT be called, stale entry removed with EvictExpired.
		var s shard[string, string]
		s.init(time.Now(), defaultConfig(), 0, func(_ string, _ string, r EvictReason) {
			mu.Lock()
			reasons = append(reasons, r)
			mu.Unlock()
		}, nil)
		s.set("stale", "owner-A", time.Second)
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()

		stalePredCalled := false
		if s.touchIf("stale", time.Minute, func(_ string) bool {
			stalePredCalled = true
			return true
		}) {
			t.Fatal("expected touchIf on lazily expired key to return false")
		}
		if stalePredCalled {
			t.Fatal("expected pred not to be called on lazily expired key")
		}
		if _, ok := s.items["stale"]; ok {
			t.Fatal("expected lazily expired key to be eagerly removed by touchIf")
		}

		mu.Lock()
		gotReasons := slices.Clone(reasons)
		mu.Unlock()
		if !slices.Equal(gotReasons, []EvictReason{EvictDeleted, EvictExpired}) {
			t.Fatalf("reasons = %v, want [deleted expired]", gotReasons)
		}

		// Nil predicate panics; closed cache returns false without calling pred.
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected TouchIf(nil) to panic")
				}
			}()
			c.TouchIf("k", nil)
		}()
		c.Close()
		closedCalled := false
		if c.TouchIf("k", func(_ string) bool {
			closedCalled = true
			return true
		}) {
			t.Fatal("expected TouchIf on closed cache to return false")
		}
		if closedCalled {
			t.Fatal("expected pred not to be called on closed cache")
		}
	})
}

func TestGetWithAndGetMutWithSemantics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type stats struct {
			hits int
			tag  string
		}
		var evicts atomic.Int32
		c := NewBuilder[string, stats]().
			Shards(1).
			WheelSize(60).
			OnEvict(func(_ string, _ stats, _ EvictReason) {
				evicts.Add(1)
			}).
			Build()
		defer c.Close()

		// Absent key does not invoke fn.
		called := false
		if got, ok := c.GetWith("missing", func(v stats) int {
			called = true
			return v.hits
		}); ok || got != 0 || called {
			t.Fatalf("GetWith(missing) = (%d, %v, called=%v), want (0, false, false)", got, ok, called)
		}
		if got, ok := c.GetMutWith("missing", func(v stats) (stats, int) {
			called = true
			return v, v.hits
		}); ok || got != 0 || called {
			t.Fatalf("GetMutWith(missing) = (%d, %v, called=%v), want (0, false, false)", got, ok, called)
		}

		// Live key: GetMutWith updates value without changing TTL or triggering EvictReplaced.
		c.WithTTL(10*time.Second).Set("s1", stats{hits: 1, tag: "alpha"})
		time.Sleep(3 * time.Second)
		synctest.Wait()

		newHits, ok := c.GetMutWith("s1", func(v stats) (stats, int) {
			v.hits += 5
			v.tag = "beta"
			return v, v.hits
		})
		if !ok || newHits != 6 {
			t.Fatalf("GetMutWith(s1) = (%d, %v), want (6, true)", newHits, ok)
		}
		if evicts.Load() != 0 {
			t.Fatalf("GetMutWith must not trigger OnEvict, got %d", evicts.Load())
		}

		gotTag, ok := c.GetWith("s1", func(v stats) string {
			return fmt.Sprintf("%s:%d", v.tag, v.hits)
		})
		if !ok || gotTag != "beta:6" {
			t.Fatalf("GetWith(s1) = (%q, %v), want (beta:6, true)", gotTag, ok)
		}

		// Remaining TTL must stay ~7s (not reset to 10s).
		_, remTTL, ok := c.GetWithTTL("s1")
		if !ok || remTTL < 6*time.Second || remTTL > 8*time.Second {
			t.Fatalf("remaining TTL after GetMutWith = %v (ok=%v), want ~7s", remTTL, ok)
		}

		// Lazily expired entry directly on shard:
		// GetWith skips write lock and returns (zero, false); GetMutWith cleans up and fires EvictExpired.
		var reasons []EvictReason
		var s shard[string, stats]
		s.init(time.Now(), defaultConfig(), 0, func(_ string, _ stats, r EvictReason) {
			reasons = append(reasons, r)
		}, nil)
		s.set("stale", stats{hits: 9}, time.Second)
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()

		fnCalled := false
		if _, ok := s.getWith("stale", func(v stats) int {
			fnCalled = true
			return v.hits
		}); ok || fnCalled {
			t.Fatalf("s.getWith(stale) = (ok=%v, fnCalled=%v), want (false, false)", ok, fnCalled)
		}
		if len(reasons) != 0 {
			t.Fatalf("getWith must not trigger OnEvict, got %v", reasons)
		}
		if _, ok := s.getMutWith("stale", func(v stats) (stats, int) {
			fnCalled = true
			return v, v.hits
		}); ok || fnCalled {
			t.Fatalf("s.getMutWith(stale) = (ok=%v, fnCalled=%v), want (false, false)", ok, fnCalled)
		}
		if !slices.Equal(reasons, []EvictReason{EvictExpired}) {
			t.Fatalf("reasons after getMutWith(stale) = %v, want [expired]", reasons)
		}
		if _, ok := s.items["stale"]; ok {
			t.Fatal("expected stale entry to be eagerly deleted by getMutWith")
		}

		// Nil callback panics; closed cache returns (zero, false) without calling fn.
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected GetWith(nil) to panic")
				}
			}()
			_, _ = c.GetWith("s1", (func(stats) int)(nil))
		}()
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected GetMutWith(nil) to panic")
				}
			}()
			_, _ = c.GetMutWith("s1", (func(stats) (stats, int))(nil))
		}()

		c.Close()
		closedCalled := false
		if _, ok := c.GetWith("s1", func(_ stats) int {
			closedCalled = true
			return 1
		}); ok || closedCalled {
			t.Fatal("expected GetWith on closed cache to return (0, false) without calling fn")
		}
		if _, ok := c.GetMutWith("s1", func(v stats) (stats, int) {
			closedCalled = true
			return v, 1
		}); ok || closedCalled {
			t.Fatal("expected GetMutWith on closed cache to return (0, false) without calling fn")
		}
	})

	// Concurrent GetWith + GetMutWith on a composite map field must be race-free under -race.
	type groupState struct {
		members map[int]struct{}
		version int
	}
	c := NewBuilder[string, groupState]().Shards(4).DefaultTTL(time.Minute).Build()
	defer c.Close()

	c.Set("group:1", groupState{members: make(map[int]struct{})})

	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range 200 {
				id := w*1000 + i
				c.GetMutWith("group:1", func(g groupState) (groupState, int) {
					g.members[id] = struct{}{}
					g.version++
					return g, g.version
				})
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			for i := range 200 {
				_, _ = c.GetWith("group:1", func(g groupState) bool {
					_, ok := g.members[i]
					return ok
				})
			}
		})
	}
	wg.Wait()

	finalLen, ok := c.GetWith("group:1", func(g groupState) int {
		return len(g.members)
	})
	if !ok || finalLen != 800 {
		t.Fatalf("final group members len = (%d, %v), want (800, true)", finalLen, ok)
	}
}

func TestPredicateAndCallbackPanicReleasesShardLock(t *testing.T) {
	type counter struct {
		count int
	}
	c := NewBuilder[string, counter]().Shards(1).DefaultTTL(time.Minute).Build()
	defer c.Close()

	c.Set("k", counter{count: 10})

	expectPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("%s: expected panic, got nil", name)
			}
		}()
		fn()
	}

	expectPanic("SetIf(live)", func() {
		c.SetIf("k", counter{count: 20}, func(_ counter, _ bool) bool { panic("setif live boom") })
	})
	expectPanic("SetIf(absent)", func() {
		c.SetIf("absent", counter{count: 20}, func(_ counter, _ bool) bool { panic("setif absent boom") })
	})
	expectPanic("TouchIf", func() {
		c.TouchIf("k", func(_ counter) bool { panic("touchif boom") })
	})
	expectPanic("GetWith", func() {
		_, _ = c.GetWith("k", func(_ counter) int { panic("getwith boom") })
	})
	expectPanic("GetMutWith", func() {
		_, _ = c.GetMutWith("k", func(v counter) (counter, int) {
			v.count = 999
			panic("getmutwith boom")
		})
	})

	// Shard lock must have been released cleanly and partial value-struct mutation must NOT be written back.
	got, ok := c.Get("k")
	if !ok || got.count != 10 {
		t.Fatalf("Get(k) after panics = (%+v, %v), want ({10}, true)", got, ok)
	}
	c.Set("k", counter{count: 42})
	if got, ok := c.Get("k"); !ok || got.count != 42 {
		t.Fatalf("Get(k) after recovery Set = (%+v, %v), want ({42}, true)", got, ok)
	}
}

func BenchmarkCacheSet(b *testing.B) {
	c := NewBuilder[int, int]().Shards(32).DefaultTTL(time.Minute).Build()
	defer c.Close()

	b.ResetTimer()
	for i := range b.N {
		c.Set(i&4095, i)
	}
}

func BenchmarkCacheWithTTLSet(b *testing.B) {
	c := NewBuilder[int, int]().Shards(32).Build()
	defer c.Close()

	b.ResetTimer()
	for i := range b.N {
		c.WithTTL(time.Minute).Set(i&4095, i)
	}
}

func BenchmarkCacheSetIf(b *testing.B) {
	c := NewBuilder[int, int]().Shards(32).DefaultTTL(time.Minute).Build()
	defer c.Close()

	b.ResetTimer()
	for i := range b.N {
		c.SetIf(i&4095, i, func(old int, exists bool) bool {
			return !exists || old != i
		})
	}
}

func BenchmarkCacheTouchIf(b *testing.B) {
	c := NewBuilder[int, int]().Shards(32).DefaultTTL(time.Minute).Build()
	defer c.Close()

	for i := range 4096 {
		c.Set(i, i)
	}

	b.ResetTimer()
	for i := range b.N {
		c.TouchIf(i&4095, func(v int) bool {
			return v >= 0
		})
	}
}

func BenchmarkCacheGet(b *testing.B) {
	c := NewBuilder[int, int]().Shards(32).DefaultTTL(time.Minute).Build()
	defer c.Close()

	for i := range 4096 {
		c.Set(i, i)
	}
	_, _ = c.Get(0)

	b.ResetTimer()
	for i := range b.N {
		_, _ = c.Get(i & 4095)
	}
}

func BenchmarkCacheGetWith(b *testing.B) {
	c := NewBuilder[int, int]().Shards(32).DefaultTTL(time.Minute).Build()
	defer c.Close()

	for i := range 4096 {
		c.Set(i, i)
	}

	b.ResetTimer()
	for i := range b.N {
		_, _ = c.GetWith(i&4095, func(v int) int {
			return v + 1
		})
	}
}

func BenchmarkCacheGetMutWith(b *testing.B) {
	c := NewBuilder[int, int]().Shards(32).DefaultTTL(time.Minute).Build()
	defer c.Close()

	for i := range 4096 {
		c.Set(i, i)
	}

	b.ResetTimer()
	for i := range b.N {
		_, _ = c.GetMutWith(i&4095, func(v int) (int, int) {
			v++
			return v, v
		})
	}
}

func BenchmarkCacheParallelGet(b *testing.B) {
	c := NewBuilder[int, int]().Shards(32).DefaultTTL(time.Minute).Build()
	defer c.Close()

	for i := range 4096 {
		c.Set(i, i)
	}
	_ = c.Len()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_, _ = c.Get(i & 4095)
			i++
		}
	})
}

func BenchmarkCacheParallelHotKeyGet(b *testing.B) {
	c := NewBuilder[string, int]().Shards(32).DefaultTTL(time.Minute).Build()
	defer c.Close()

	c.Set("group:10086:members", 10000)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = c.Get("group:10086:members")
		}
	})
}
