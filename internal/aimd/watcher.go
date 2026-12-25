package aimd

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/fsnotify/fsnotify"
)

const (
	// TenantsConfigFile is the filename inside the mounted ConfigMap directory.
	TenantsConfigFile   = "tenants.json"
	defaultPollInterval = 5 * time.Second
)

// WatcherOption configures a ThrottleWatcher.
type WatcherOption func(*ThrottleWatcher)

// WithPollInterval overrides the fallback polling interval.
func WithPollInterval(d time.Duration) WatcherOption {
	return func(w *ThrottleWatcher) {
		if d > 0 {
			w.pollInterval = d
		}
	}
}

// ThrottleWatcher watches a mounted ConfigMap directory for tenants.json changes
// (including Kubernetes atomic ..data symlink swaps) and syncs caps into a Limiter.
type ThrottleWatcher struct {
	dir          string
	limiter      *Limiter
	pollInterval time.Duration
}

// NewThrottleWatcher creates a ThrottleWatcher for dir updating limiter.
func NewThrottleWatcher(dir string, limiter *Limiter, opts ...WatcherOption) *ThrottleWatcher {
	w := &ThrottleWatcher{
		dir:          dir,
		limiter:      limiter,
		pollInterval: defaultPollInterval,
	}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

// Reload reads tenants.json from the watched directory and atomically updates limiter.
// Missing files clear caps only if not an error; malformed JSON preserves the last known-good map.
func (w *ThrottleWatcher) Reload() error {
	path := filepath.Join(w.dir, TenantsConfigFile)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if len(data) == 0 {
		w.limiter.SyncTenantCaps(nil)
		return nil
	}
	var caps map[string]int
	if err := json.Unmarshal(data, &caps); err != nil {
		return err
	}
	w.limiter.SyncTenantCaps(caps)
	return nil
}

// Run performs an initial reload and watches dir with fsnotify plus a fallback ticker until ctx is cancelled.
func (w *ThrottleWatcher) Run(ctx context.Context) error {
	if err := w.Reload(); err != nil {
		log.Printf("throttle watcher initial reload failed (%s): %v", w.dir, err)
	}

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	defer func() { _ = watcher.Close() }()

	if err := watcher.Add(w.dir); err != nil {
		return err
	}

	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case event, ok := <-watcher.Events:
			if !ok {
				return nil
			}
			base := filepath.Base(event.Name)
			if base == TenantsConfigFile || base == "..data" {
				if err := w.Reload(); err != nil {
					log.Printf("throttle watcher reload failed (%s): %v", event.Name, err)
				}
			}
		case err, ok := <-watcher.Errors:
			if !ok {
				return nil
			}
			log.Printf("throttle watcher error: %v", err)
		case <-ticker.C:
			if err := w.Reload(); err != nil {
				log.Printf("throttle watcher poll reload failed (%s): %v", w.dir, err)
			}
		}
	}
}
