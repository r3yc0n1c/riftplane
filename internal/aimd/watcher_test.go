package aimd_test

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/r3yc0n1c/riftplane/internal/aimd"
)

func TestSyncTenantCaps(t *testing.T) {
	l := aimd.NewLimiter()
	l.SetTenantCap("tenant-a", 1)
	l.SetTenantCap("tenant-b", 1)

	// Replace caps: keep tenant-a capped at 2, remove tenant-b, add tenant-c capped at 1, ignore <= 0.
	l.SyncTenantCaps(map[string]int{
		"tenant-a": 2,
		"tenant-c": 1,
		"tenant-d": 0,
	})

	if got := l.Limit(); got != 16 {
		t.Fatalf("Limit() changed by SyncTenantCaps: got %d, want 16", got)
	}

	// tenant-a: allowed 2, rejected on 3rd.
	r1, _, ok := l.Acquire("tenant-a")
	if !ok {
		t.Fatal("tenant-a #1 rejected")
	}
	r2, _, ok := l.Acquire("tenant-a")
	if !ok {
		t.Fatal("tenant-a #2 rejected")
	}
	if _, _, ok := l.Acquire("tenant-a"); ok {
		t.Fatal("tenant-a #3 accepted, want capped at 2")
	}
	r1(nil)
	r2(nil)

	// tenant-b: removed -> unthrottled (can hold > 1).
	rb1, _, ok := l.Acquire("tenant-b")
	if !ok {
		t.Fatal("tenant-b #1 rejected")
	}
	rb2, _, ok := l.Acquire("tenant-b")
	if !ok {
		t.Fatal("tenant-b #2 rejected, want unthrottled after SyncTenantCaps")
	}
	rb1(nil)
	rb2(nil)

	// tenant-c: capped at 1.
	rc1, _, ok := l.Acquire("tenant-c")
	if !ok {
		t.Fatal("tenant-c #1 rejected")
	}
	if _, _, ok := l.Acquire("tenant-c"); ok {
		t.Fatal("tenant-c #2 accepted, want capped at 1")
	}
	rc1(nil)

	// Concurrent safety check under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if id%2 == 0 {
					l.SyncTenantCaps(map[string]int{"tenant-a": 1 + (j % 3)})
				} else if rel, _, ok := l.Acquire("tenant-a"); ok {
					rel(nil)
				}
			}
		}(i)
	}
	wg.Wait()
}

func swapConfigMapFile(t *testing.T, dir, content string) {
	t.Helper()
	verDir, err := os.MkdirTemp(dir, "..ver-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	if err := os.WriteFile(filepath.Join(verDir, "tenants.json"), []byte(content), 0o600); err != nil {
		t.Fatalf("write tenants.json: %v", err)
	}
	tmpLink := filepath.Join(dir, "..data_tmp")
	dataLink := filepath.Join(dir, "..data")
	_ = os.Remove(tmpLink)
	if err := os.Symlink(filepath.Base(verDir), tmpLink); err != nil {
		t.Fatalf("symlink tmp: %v", err)
	}
	if err := os.Rename(tmpLink, dataLink); err != nil {
		t.Fatalf("rename ..data: %v", err)
	}
}

func TestThrottleWatcher_AtomicSwapAndMalformedJSON(t *testing.T) {
	dir := t.TempDir()
	swapConfigMapFile(t, dir, `{"noisy": 1}`)
	if err := os.Symlink(filepath.Join("..data", "tenants.json"), filepath.Join(dir, "tenants.json")); err != nil {
		t.Fatalf("symlink tenants.json: %v", err)
	}

	l := aimd.NewLimiter()
	w := aimd.NewThrottleWatcher(dir, l, aimd.WithPollInterval(50*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	// Initial load caps "noisy" at 1.
	waitForCap(t, l, "noisy", 1)

	// Malformed JSON must preserve last known-good cap ("noisy": 1).
	swapConfigMapFile(t, dir, `{not-valid-json`)
	time.Sleep(150 * time.Millisecond)
	r1, _, ok := l.Acquire("noisy")
	if !ok {
		t.Fatal("noisy #1 rejected after malformed JSON")
	}
	if _, _, ok := l.Acquire("noisy"); ok {
		t.Fatal("noisy #2 accepted after malformed JSON, want cap preserved at 1")
	}
	r1(nil)

	// Valid swap with empty object unthrottles "noisy".
	swapConfigMapFile(t, dir, `{}`)
	waitForUnthrottled(t, l, "noisy")

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("watcher Run returned error: %v", err)
	}
}

func waitForCap(t *testing.T, l *aimd.Limiter, tenant string, cap int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var held []func(error)
		for i := 0; i < cap; i++ {
			rel, _, ok := l.Acquire(tenant)
			if !ok {
				break
			}
			held = append(held, rel)
		}
		extraRel, _, extraOK := l.Acquire(tenant)
		if extraOK {
			extraRel(nil)
		}
		for _, r := range held {
			r(nil)
		}
		if len(held) == cap && !extraOK {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for tenant %q cap=%d", tenant, cap)
}

func waitForUnthrottled(t *testing.T, l *aimd.Limiter, tenant string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r1, _, ok1 := l.Acquire(tenant)
		r2, _, ok2 := l.Acquire(tenant)
		if r1 != nil {
			r1(nil)
		}
		if r2 != nil {
			r2(nil)
		}
		if ok1 && ok2 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for tenant %q to unthrottle", tenant)
}
