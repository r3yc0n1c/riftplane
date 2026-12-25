package aimd

import (
	"math/rand/v2"
	"sync"
	"time"
)

const (
	defaultMinLimit     = 4
	defaultInitialLimit = 16
	defaultMaxLimit     = 128
	emaAlpha            = 0.2
	rttMinWindow        = 30 * time.Second
	minRetryAfterMs     = 100
	maxRetryAfterMs     = 500
)

// Clock provides current time for deterministic RTT and decay measurements.
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// Option configures a Limiter.
type Option func(*Limiter)

// WithClock injects a custom Clock (primarily for deterministic testing).
func WithClock(c Clock) Option {
	return func(l *Limiter) {
		if c != nil {
			l.clock = c
		}
	}
}

// Limiter implements a Vegas / latency-gradient AIMD concurrency limiter.
type Limiter struct {
	mu             sync.Mutex
	clock          Clock
	limit          int
	inflight       int
	rttMin         float64
	rttMinAt       time.Time
	rttCurr        float64
	tenantCaps     map[string]int
	tenantInflight map[string]int
}

// NewLimiter creates a Limiter with SPEC.md defaults (min=4, initial=16, max=128).
func NewLimiter(opts ...Option) *Limiter {
	l := &Limiter{
		clock:          realClock{},
		limit:          defaultInitialLimit,
		tenantCaps:     make(map[string]int),
		tenantInflight: make(map[string]int),
	}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

// Limit returns the current concurrency limit.
func (l *Limiter) Limit() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit
}

// Inflight returns the number of currently active requests.
func (l *Limiter) Inflight() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inflight
}

// RTTGradient returns the current rtt_min / rtt_curr ratio (0 before the first sample).
func (l *Limiter) RTTGradient() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.rttCurr <= 0 {
		return 0
	}
	return l.rttMin / l.rttCurr
}

// SetTenantCap sets a per-tenant concurrency cap. A cap <= 0 removes the override.
func (l *Limiter) SetTenantCap(tenantID string, max int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if max <= 0 {
		delete(l.tenantCaps, tenantID)
		return
	}
	l.tenantCaps[tenantID] = max
}

// SyncTenantCaps atomically replaces the per-tenant concurrency cap map.
// Tenants absent from caps (or with value <= 0) are automatically unthrottled.
func (l *Limiter) SyncTenantCaps(caps map[string]int) {
	next := make(map[string]int, len(caps))
	for tenantID, maxCap := range caps {
		if maxCap > 0 {
			next[tenantID] = maxCap
		}
	}
	l.mu.Lock()
	l.tenantCaps = next
	l.mu.Unlock()
}

// Acquire attempts to admit a request for tenantID.
// If admitted, ok is true and the caller must invoke release(err) upon completion.
// If rejected, ok is false and retryAfter is jittered between 100ms and 500ms.
func (l *Limiter) Acquire(tenantID string) (release func(error), retryAfter time.Duration, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.inflight >= l.limit {
		jitterMs := minRetryAfterMs + rand.IntN(maxRetryAfterMs-minRetryAfterMs+1)
		return nil, time.Duration(jitterMs) * time.Millisecond, false
	}
	if cap, ok := l.tenantCaps[tenantID]; ok && l.tenantInflight[tenantID] >= cap {
		jitterMs := minRetryAfterMs + rand.IntN(maxRetryAfterMs-minRetryAfterMs+1)
		return nil, time.Duration(jitterMs) * time.Millisecond, false
	}

	l.inflight++
	l.tenantInflight[tenantID]++
	start := l.clock.Now()
	var once sync.Once
	return func(err error) {
		once.Do(func() {
			now := l.clock.Now()
			rtt := float64(now.Sub(start))
			if rtt <= 0 {
				rtt = 1
			}
			l.mu.Lock()
			defer l.mu.Unlock()
			inflightBefore := l.inflight
			l.inflight--
			if l.tenantInflight[tenantID] <= 1 {
				delete(l.tenantInflight, tenantID)
			} else {
				l.tenantInflight[tenantID]--
			}

			if err != nil {
				l.limit = max(defaultMinLimit, int(float64(l.limit)*0.7))
				return
			}

			if l.rttMin == 0 || now.Sub(l.rttMinAt) >= rttMinWindow {
				l.rttMin = rtt
				l.rttMinAt = now
				l.rttCurr = rtt
			} else {
				l.rttCurr = emaAlpha*rtt + (1-emaAlpha)*l.rttCurr
				if rtt < l.rttMin {
					l.rttMin = rtt
					l.rttMinAt = now
				}
			}

			gradient := l.rttMin / l.rttCurr
			if gradient < 0.5 {
				l.limit = max(defaultMinLimit, int(float64(l.limit)*0.7))
			} else if float64(inflightBefore) >= 0.8*float64(l.limit) && gradient >= 0.8 {
				if l.limit < defaultMaxLimit {
					l.limit++
				}
			}
		})
	}, 0, true
}
