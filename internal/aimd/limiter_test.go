package aimd_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/r3yc0n1c/riftplane/internal/aimd"
)

func TestAdmissionCap(t *testing.T) {
	l := aimd.NewLimiter()
	if got := l.Limit(); got != 16 {
		t.Fatalf("initial Limit() = %d, want 16", got)
	}

	releases := make([]func(error), 0, 16)
	for i := 0; i < 16; i++ {
		rel, retryAfter, ok := l.Acquire("tenant-a")
		if !ok {
			t.Fatalf("Acquire #%d failed, want ok=true", i+1)
		}
		if retryAfter != 0 {
			t.Fatalf("Acquire #%d retryAfter = %v, want 0", i+1, retryAfter)
		}
		releases = append(releases, rel)
	}

	// 17th must be rejected with jittered retryAfter in [100ms, 500ms]
	_, retryAfter, ok := l.Acquire("tenant-a")
	if ok {
		t.Fatal("17th Acquire succeeded, want ok=false")
	}
	if retryAfter < 100*time.Millisecond || retryAfter > 500*time.Millisecond {
		t.Fatalf("17th Acquire retryAfter = %v, want in [100ms, 500ms]", retryAfter)
	}

	// Releasing one slot allows a subsequent Acquire
	releases[0](nil)
	rel, _, ok := l.Acquire("tenant-a")
	if !ok {
		t.Fatal("Acquire after release failed, want ok=true")
	}
	rel(nil)
	for _, r := range releases[1:] {
		r(nil)
	}
}

type fakeClock struct {
	now time.Time
}

func (f *fakeClock) Now() time.Time        { return f.now }
func (f *fakeClock) Advance(d time.Duration) { f.now = f.now.Add(d) }

func TestAdditiveIncrease(t *testing.T) {
	clk := &fakeClock{now: time.Unix(1000, 0)}
	l := aimd.NewLimiter(aimd.WithClock(clk))

	// Hold 13 inflight (13 >= 0.8 * 16 = 12.8)
	releases := make([]func(error), 0, 14)
	for i := 0; i < 13; i++ {
		rel, _, ok := l.Acquire("tenant-a")
		if !ok {
			t.Fatalf("Acquire #%d failed", i+1)
		}
		releases = append(releases, rel)
	}

	// Complete one with 10ms RTT while 13 are inflight -> gradient=1.0 >= 0.8 -> limit=17
	clk.Advance(10 * time.Millisecond)
	releases[0](nil)
	if got := l.Limit(); got != 17 {
		t.Fatalf("Limit() after 1st saturated completion = %d, want 17", got)
	}

	// Clean up remaining
	for _, r := range releases[1:] {
		r(nil)
	}

	// Verify cap at 128: drive limit up to 128
	for l.Limit() < 128 {
		cur := l.Limit()
		needed := int(0.8*float64(cur) + 0.9999) // ceil(0.8 * cur)
		var held []func(error)
		for i := 0; i < needed; i++ {
			rel, _, ok := l.Acquire("tenant-a")
			if !ok {
				t.Fatalf("Acquire failed at limit=%d, i=%d", cur, i)
			}
			held = append(held, rel)
		}
		clk.Advance(10 * time.Millisecond)
		held[0](nil)
		for _, r := range held[1:] {
			r(nil)
		}
	}

	if got := l.Limit(); got != 128 {
		t.Fatalf("Limit() = %d, want 128", got)
	}

	// One more saturated completion must not exceed 128
	var held []func(error)
	for i := 0; i < 110; i++ {
		rel, _, ok := l.Acquire("tenant-a")
		if !ok {
			t.Fatalf("Acquire failed at limit=128, i=%d", i)
		}
		held = append(held, rel)
	}
	clk.Advance(10 * time.Millisecond)
	held[0](nil)
	if got := l.Limit(); got != 128 {
		t.Fatalf("Limit() exceeded max: got %d, want 128", got)
	}
	for _, r := range held[1:] {
		r(nil)
	}
}

func TestNoIdleInflation(t *testing.T) {
	clk := &fakeClock{now: time.Unix(1000, 0)}
	l := aimd.NewLimiter(aimd.WithClock(clk))

	// Hold 12 inflight (< 0.8 * 16 = 12.8) and complete repeatedly
	for round := 0; round < 10; round++ {
		releases := make([]func(error), 0, 12)
		for i := 0; i < 12; i++ {
			rel, _, ok := l.Acquire("tenant-a")
			if !ok {
				t.Fatalf("Acquire failed at round %d, i=%d", round, i)
			}
			releases = append(releases, rel)
		}
		clk.Advance(10 * time.Millisecond)
		for _, r := range releases {
			r(nil)
		}
	}

	if got := l.Limit(); got != 16 {
		t.Fatalf("Limit() = %d, want 16 (no idle inflation)", got)
	}
}

func TestMultiplicativeDecrease(t *testing.T) {
	clk := &fakeClock{now: time.Unix(1000, 0)}
	l := aimd.NewLimiter(aimd.WithClock(clk))

	// Establish baseline rttMin = 10ms
	rel, _, ok := l.Acquire("tenant-a")
	if !ok {
		t.Fatal("Acquire failed")
	}
	clk.Advance(10 * time.Millisecond)
	rel(nil)

	// Spike latency to 100ms -> rttCurr = 0.2*100 + 0.8*10 = 28ms -> gradient = 10/28 = 0.357 < 0.5
	rel, _, ok = l.Acquire("tenant-a")
	if !ok {
		t.Fatal("Acquire failed")
	}
	clk.Advance(100 * time.Millisecond)
	rel(nil)

	// floor(16 * 0.7) = 11
	if got := l.Limit(); got != 11 {
		t.Fatalf("Limit() after gradient < 0.5 = %d, want 11", got)
	}

	// Continue spiking to drive limit down to floor 4
	for i := 0; i < 10; i++ {
		rel, _, ok = l.Acquire("tenant-a")
		if !ok {
			t.Fatal("Acquire failed")
		}
		clk.Advance(100 * time.Millisecond)
		rel(nil)
	}
	if got := l.Limit(); got != 4 {
		t.Fatalf("Limit() floor = %d, want 4", got)
	}
}

func TestHardErrorBackoff(t *testing.T) {
	clk := &fakeClock{now: time.Unix(1000, 0)}
	l := aimd.NewLimiter(aimd.WithClock(clk))

	// Fast 1ms request that fails with a hard error -> must still back off immediately
	rel, _, ok := l.Acquire("tenant-a")
	if !ok {
		t.Fatal("Acquire failed")
	}
	clk.Advance(1 * time.Millisecond)
	rel(context.DeadlineExceeded)

	if got := l.Limit(); got != 11 {
		t.Fatalf("Limit() after hard error = %d, want 11", got)
	}
}

func TestRTTMinDecay(t *testing.T) {
	clk := &fakeClock{now: time.Unix(1000, 0)}
	l := aimd.NewLimiter(aimd.WithClock(clk))

	// Establish low baseline rttMin = 5ms at t=0
	rel, _, ok := l.Acquire("tenant-a")
	if !ok {
		t.Fatal("Acquire failed")
	}
	clk.Advance(5 * time.Millisecond)
	rel(nil)

	// Advance past 30s rtt_min_window
	clk.Advance(31 * time.Second)

	// Now baseline shifts to 20ms; without decay, rttMin=5ms would cause gradient < 0.5 and drop limit
	for round := 0; round < 5; round++ {
		rel, _, ok = l.Acquire("tenant-a")
		if !ok {
			t.Fatalf("Acquire failed at round %d", round)
		}
		clk.Advance(20 * time.Millisecond)
		rel(nil)
	}

	if got := l.Limit(); got != 16 {
		t.Fatalf("Limit() = %d, want 16 (rttMin should have decayed after 30s)", got)
	}
}

func TestPerTenantCap(t *testing.T) {
	l := aimd.NewLimiter()
	l.SetTenantCap("tenant-a", 2)

	r1, _, ok := l.Acquire("tenant-a")
	if !ok {
		t.Fatal("1st Acquire for tenant-a failed")
	}
	r2, _, ok := l.Acquire("tenant-a")
	if !ok {
		t.Fatal("2nd Acquire for tenant-a failed")
	}

	// 3rd for tenant-a must be rejected
	_, retryAfter, ok := l.Acquire("tenant-a")
	if ok {
		t.Fatal("3rd Acquire for tenant-a succeeded, want ok=false")
	}
	if retryAfter < 100*time.Millisecond || retryAfter > 500*time.Millisecond {
		t.Fatalf("retryAfter = %v, want in [100ms, 500ms]", retryAfter)
	}

	// tenant-b is unaffected
	rb, _, ok := l.Acquire("tenant-b")
	if !ok {
		t.Fatal("Acquire for tenant-b failed")
	}

	r1(nil)
	r2(nil)
	rb(nil)

	// After release, tenant-a can acquire again
	r3, _, ok := l.Acquire("tenant-a")
	if !ok {
		t.Fatal("Acquire for tenant-a after release failed")
	}
	r3(nil)
}

func TestConcurrencyRace(t *testing.T) {
	l := aimd.NewLimiter()
	const goroutines = 200
	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func(id int) {
			defer wg.Done()
			tenant := "tenant-a"
			if id%2 == 0 {
				tenant = "tenant-b"
			}
			if id%25 == 0 {
				l.SetTenantCap("tenant-b", 8)
			}
			for j := 0; j < 20; j++ {
				rel, _, ok := l.Acquire(tenant)
				if ok {
					_ = l.Limit()
					_ = l.Inflight()
					if j%7 == 0 {
						rel(context.DeadlineExceeded)
					} else {
						rel(nil)
					}
				}
			}
		}(i)
	}
	wg.Wait()

	if got := l.Inflight(); got != 0 {
		t.Fatalf("final Inflight() = %d, want 0", got)
	}
}

func TestRecoveryFromMinLimit(t *testing.T) {
	clk := &fakeClock{now: time.Unix(1000, 0)}
	l := aimd.NewLimiter(aimd.WithClock(clk))

	// Establish baseline rttMin = 10ms, then spike to drive limit down to min_limit = 4.
	rel, _, ok := l.Acquire("tenant-a")
	if !ok {
		t.Fatal("Acquire failed")
	}
	clk.Advance(10 * time.Millisecond)
	rel(nil)

	for i := 0; i < 10; i++ {
		rel, _, ok = l.Acquire("tenant-a")
		if !ok {
			t.Fatal("Acquire failed during spike")
		}
		clk.Advance(100 * time.Millisecond)
		rel(nil)
	}
	if got := l.Limit(); got != 4 {
		t.Fatalf("Limit() after spike = %d, want 4", got)
	}

	// Normalize RTT (advance past rttMinWindow so baseline resets cleanly).
	clk.Advance(31 * time.Second)
	for _, want := range []int{5, 6} {
		cur := l.Limit()
		held := make([]func(error), 0, cur)
		for i := 0; i < cur; i++ {
			r, _, ok := l.Acquire("tenant-a")
			if !ok {
				t.Fatalf("Acquire failed at limit=%d, i=%d", cur, i)
			}
			held = append(held, r)
		}
		clk.Advance(10 * time.Millisecond)
		held[0](nil)
		if got := l.Limit(); got != want {
			t.Fatalf("Limit() after full-utilization healthy completion = %d, want %d", got, want)
		}
		for _, r := range held[1:] {
			r(nil)
		}
	}
}
