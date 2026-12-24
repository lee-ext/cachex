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
	c.SetWithTTL("b", 2, time.Minute)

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
	c1.SetWithTTL("k", 7, time.Minute)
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
		c.SetWithTTL("perm", "v2", NoTTL)
		if !c.SetNX("nx", "v3") {
			t.Fatal("expected SetNX to succeed")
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
	assertPanics("SetNX", func() { c.SetNX("k", 1) })
	assertPanics("Touch", func() { c.Touch("k") })
	assertPanics("DefaultTTL(0)", func() { NewBuilder[string, int]().DefaultTTL(0).Build() })
	assertPanics("DefaultTTL(-5s)", func() { NewBuilder[string, int]().DefaultTTL(-5 * time.Second).Build() })

	// *WithTTL methods must still work without DefaultTTL.
	c.SetWithTTL("k", 1, time.Minute)
	if v, ok := c.Get("k"); !ok || v != 1 {
		t.Fatalf("Get(k) = (%d, %v), want (1, true)", v, ok)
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

		s.set("k", "v", 500*time.Millisecond, false)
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
			c.SetWithTTL(i, struct{}{}, ttl)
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
			c.SetWithTTL(i, struct{}{}, ttl)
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
		c.SetWithTTL("long3", "3", 3*time.Hour)
		c.SetWithTTL("long1", "1", 1*time.Hour)
		c.SetWithTTL("long2", "2", 2*time.Hour)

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

		c.SetWithTTL("short", 100, 3*time.Second)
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
		c.SetWithTTL("week", "7d", 7*24*time.Hour)
		c.SetWithTTL("two_hours", "2h", 2*time.Hour)
		c.SetWithTTL("ninety_sec", "90s", 90*time.Second)
		c.SetWithTTL("three_min", "3m", 3*time.Minute)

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

		c.SetWithTTL("k", "v1", 2*time.Second)
		time.Sleep(time.Second)
		synctest.Wait()

		// Overwrite with a longer TTL before v1 expires.
		c.SetWithTTL("k", "v2", 10*time.Second)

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
		for i := range 200 {
			c.SetWithTTL("hot", i, time.Hour)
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
		c.SetWithTTL("temp", "ephemeral", 10*time.Second)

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

func TestSetNX(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewBuilder[string, string]().Shards(1).WheelSize(16).Build()
		defer c.Close()

		if !c.SetNXWithTTL("msg:1", "first", time.Second) {
			t.Fatal("expected first SetNXWithTTL to succeed")
		}
		if c.SetNXWithTTL("msg:1", "second", time.Second) {
			t.Fatal("expected duplicate SetNXWithTTL to fail while live")
		}
		if v, ok := c.Get("msg:1"); !ok || v != "first" {
			t.Fatalf("Get(msg:1) = (%q, %v), want (first, true)", v, ok)
		}

		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()

		if !c.SetNXWithTTL("msg:1", "second", 5*time.Second) {
			t.Fatal("expected SetNXWithTTL to succeed after expiration")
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

		if c.TouchWithTTL("missing", time.Minute) {
			t.Fatal("expected TouchWithTTL on missing key to return false")
		}

		c.SetWithTTL("sess:1", "online", 3*time.Second)
		time.Sleep(2 * time.Second)
		synctest.Wait()

		// Renew TTL to 10s before original 3s expiration.
		if !c.TouchWithTTL("sess:1", 10*time.Second) {
			t.Fatal("expected TouchWithTTL on live key to succeed")
		}

		time.Sleep(3 * time.Second)
		synctest.Wait()
		if v, ok := c.Get("sess:1"); !ok || v != "online" {
			t.Fatalf("expected renewed key to stay alive, got (%q, %v)", v, ok)
		}

		// TouchWithTTL with NoTTL removes expiration.
		if !c.TouchWithTTL("sess:1", NoTTL) {
			t.Fatal("expected TouchWithTTL(NoTTL) to succeed")
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if v, ttl, ok := c.GetWithTTL("sess:1"); !ok || v != "online" || ttl != NoTTL {
			t.Fatalf("GetWithTTL(sess:1) = (%q, %v, %v), want (online, NoTTL, true)", v, ttl, ok)
		}

		// TouchWithTTL with 0 expires (deletes) the key immediately.
		if !c.TouchWithTTL("sess:1", 0) {
			t.Fatal("expected TouchWithTTL(0) on live key to return true")
		}
		if _, ok := c.Get("sess:1"); ok {
			t.Fatal("expected key to be deleted after TouchWithTTL(0)")
		}
	})
}

func TestZeroAndNegativeTTLImmediateExpire(t *testing.T) {
	c := NewBuilder[string, string]().Shards(4).Build()
	defer c.Close()

	// 0 and negative TTLs other than NoTTL (-1) must not store entries.
	c.SetWithTTL("zero", "v", 0)
	c.SetWithTTL("past", "v", -5*time.Second)
	if c.Has("zero") || c.Has("past") {
		t.Fatal("expected 0 and -5s TTL entries to not be stored")
	}

	// Overwriting an existing key with ttl=0 deletes it immediately.
	c.SetWithTTL("live", "v1", time.Minute)
	c.SetWithTTL("live", "v2", 0)
	if c.Has("live") {
		t.Fatal("expected SetWithTTL(0) to delete existing key")
	}

	// SetNXWithTTL with ttl=0 must not store and must not delete existing live key.
	if c.SetNXWithTTL("nx-zero", "v", 0) {
		t.Fatal("expected SetNXWithTTL(0) to return false")
	}
	c.SetWithTTL("nx-live", "v1", time.Minute)
	if c.SetNXWithTTL("nx-live", "v2", 0) {
		t.Fatal("expected SetNXWithTTL(0) on live key to return false")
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
		c.SetWithTTL("k1", rReplaced, time.Minute)
		c.SetWithTTL("k1", rDeleted, time.Minute)
		if rReplaced.calls.Load() != 1 || EvictReason(rReplaced.reason.Load()) != EvictReplaced || rReplaced.gotKey.Load() != "k1" {
			t.Fatalf("rReplaced: calls=%d reason=%v key=%v, want 1 replaced k1", rReplaced.calls.Load(), EvictReason(rReplaced.reason.Load()), rReplaced.gotKey.Load())
		}

		// 2. EvictDeleted
		c.Delete("k1")
		if rDeleted.calls.Load() != 1 || EvictReason(rDeleted.reason.Load()) != EvictDeleted || rDeleted.gotKey.Load() != "k1" {
			t.Fatalf("rDeleted: calls=%d reason=%v key=%v, want 1 deleted k1", rDeleted.calls.Load(), EvictReason(rDeleted.reason.Load()), rDeleted.gotKey.Load())
		}

		// 3. EvictExpired (proactive wheel tick)
		c.SetWithTTL("exp", rExpired, 2*time.Second)
		time.Sleep(2010 * time.Millisecond)
		synctest.Wait()
		if rExpired.calls.Load() != 1 || EvictReason(rExpired.reason.Load()) != EvictExpired || rExpired.gotKey.Load() != "exp" {
			t.Fatalf("rExpired: calls=%d reason=%v key=%v, want 1 expired exp", rExpired.calls.Load(), EvictReason(rExpired.reason.Load()), rExpired.gotKey.Load())
		}

		// 4. EvictCapacity (MaxEntries = 3)
		capItems := []*trackedResource{
			{name: "c1"}, {name: "c2"}, {name: "c3"}, {name: "c4"},
		}
		c.SetWithTTL("c1", capItems[0], time.Minute)
		c.SetWithTTL("c2", capItems[1], time.Minute)
		c.SetWithTTL("c3", capItems[2], time.Minute)
		c.SetWithTTL("c4", capItems[3], time.Minute)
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
		c.SetWithTTL("stay", rClosed, NoTTL)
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
					c.SetWithTTL("reborn:"+key, &trackedResource{name: "reborn"}, time.Minute)
				}
			}).
			Build()
		defer c.Close()

		res := &trackedResource{name: "reentrant"}
		c.SetWithTTL("k", res, 1500*time.Millisecond)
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
		c.SetWithTTL("live", live, time.Minute)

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
		s.set("exp", expired, time.Second, false)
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
			c.SetWithTTL("fast", i, 50*time.Millisecond)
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

		for i := range total {
			c.SetWithTTL(i, struct{}{}, 50*time.Millisecond)
		}

		// A later key at 70ms must still be expired out of the cache on time by
		// tickLoop (<= 75ms) even while workers are busy running the 1000 slow
		// callbacks from the 50ms burst.
		c.SetWithTTL(total+1, struct{}{}, 70*time.Millisecond)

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
		c.SetWithTTL("forever", 1, NoTTL)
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

		c.SetWithTTL("mid-second", 2, 1200*time.Millisecond)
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
		c.SetWithTTL("sub-only", 3, 80*time.Millisecond)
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
		c.SetWithTTL("far", 1, 7*time.Second)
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

func TestNoTTLOverwriteAndSetNXLazyClock(t *testing.T) {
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

		// Overwrite a live TTL entry with NoTTL -> EvictReplaced.
		c.SetWithTTL("k", 1, 5*time.Second)
		c.SetWithTTL("k", 2, NoTTL)

		// SetNX with NoTTL on a live NoTTL key -> false.
		if c.SetNXWithTTL("k", 3, NoTTL) {
			t.Fatal("expected SetNXWithTTL(NoTTL) on live key to fail")
		}

		// SetNX with NoTTL on a lazily expired entry directly on shard -> EvictExpired.
		var s shard[string, int]
		s.init(time.Now(), defaultConfig(), 0, func(_ string, _ int, r EvictReason) {
			mu.Lock()
			reasons = append(reasons, r)
			mu.Unlock()
		}, nil)
		s.set("exp", 10, time.Second, false)
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()

		if !s.set("exp", 20, NoTTL, true) {
			t.Fatal("expected setNX(NoTTL) on lazily expired entry to succeed")
		}
		s.set("exp2", 30, time.Second, false)
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		s.set("exp2", 40, NoTTL, false)

		// Touch with NoTTL and 0 on lazily expired entries must report false and fire EvictExpired.
		s.set("exp3", 50, time.Second, false)
		s.set("exp4", 60, time.Second, false)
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

		for i := range 200 {
			c.SetWithTTL(i, i, 2*time.Second)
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

		c.SetWithTTL("boom", 1, 40*time.Millisecond)
		c.SetWithTTL("ok1", 2, 40*time.Millisecond)
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		// Subsequent expiration must still fire (tickLoop survived the panic).
		c.SetWithTTL("ok2", 3, 40*time.Millisecond)
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		if got := okExpired.Load(); got != 2 {
			t.Fatalf("sync okExpired = %d, want 2", got)
		}

		// Ordinary mutations must propagate panics to the caller.
		c.SetWithTTL("boom", 4, NoTTL)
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
		for i := range 20 {
			cClose.SetWithTTL(i, i, NoTTL)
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
		for i := range 50 {
			cWorkers.SetWithTTL(i, i, 40*time.Millisecond)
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
			s.set(k, v, ttl, false)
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
		s.set("k", 1, NoTTL, false)
		s.set("k", 2, 100*time.Millisecond, false)
		if !slices.Equal(order, []string{"notify", "evict:replaced"}) {
			t.Fatalf("overwrite order = %v, want [notify evict:replaced]", order)
		}
		order = order[:0]

		// 2. Set triggering capacity eviction with tighter 50ms TTL -> notify before EvictCapacity.
		s.set("k2", 3, 50*time.Millisecond, false)
		if !slices.Equal(order, []string{"notify", "evict:capacity"}) {
			t.Fatalf("capacity order = %v, want [notify evict:capacity]", order)
		}

		// 3. SetNX triggering capacity eviction on a NoTTL victim with 20ms TTL -> notify before EvictCapacity.
		s.clear(EvictDeleted)
		order = order[:0]
		s.set("k3", 4, NoTTL, false)
		if !s.set("k4", 5, 20*time.Millisecond, true) {
			t.Fatal("expected setNX to succeed")
		}
		if !slices.Equal(order, []string{"notify", "evict:capacity"}) {
			t.Fatalf("setNX capacity order = %v, want [notify evict:capacity]", order)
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

		c.SetWithTTL("k", 1, NoTTL)
		var wg sync.WaitGroup
		wg.Go(func() {
			c.SetWithTTL("k", 2, 20*time.Millisecond)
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

		c.SetWithTTL("k1", 1, NoTTL)
		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			c.SetWithTTL("k1", 2, 20*time.Millisecond)
		}()
		if !panicked {
			t.Fatal("expected EvictReplaced panic to propagate to caller")
		}

		c.SetWithTTL("k2", 3, 50*time.Millisecond)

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
		c.SetWithTTL("k", 0, 1250*time.Millisecond)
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
		for i := 1; i <= 100; i++ {
			c.SetWithTTL("k", i, 250*time.Millisecond)
			if !c.TouchWithTTL("k", 250*time.Millisecond) {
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

		c.SetWithTTL("far", 0, 7*time.Second)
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
		for i := 1; i <= 50; i++ {
			c.SetWithTTL("far", i, 3*time.Second)
			if !c.TouchWithTTL("far", 3*time.Second) {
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

		c.SetWithTTL("ghost", 1, 7*time.Second)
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
		c.SetWithTTL("o3", 3, 120*time.Second)
		c.SetWithTTL("o1", 1, 40*time.Second)
		c.SetWithTTL("o2", 2, 80*time.Second)

		// Keep every single 1s tick busy (didWork == true) from t=1..15s.
		for sec := 1; sec <= 15; sec++ {
			c.SetWithTTL(fmt.Sprintf("busy-%d", sec), sec, time.Duration(sec)*time.Second)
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

func BenchmarkCacheSet(b *testing.B) {
	c := NewBuilder[int, int]().Shards(32).DefaultTTL(time.Minute).Build()
	defer c.Close()

	b.ResetTimer()
	for i := range b.N {
		c.Set(i&4095, i)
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
