package ratelimit

import (
	"context"
	"sync"
	"time"
)

// ConcurrencyConfig controls dual-level in-flight execution slots and the
// optional shallow queue. Queue is disabled by default (QueueCapacity == 0).
type ConcurrencyConfig struct {
	GlobalMax        int
	DemoKeyMax       int
	KeyMax           int
	QueueCapacity    int
	QueueMaxWait     time.Duration
	QueueAllowedKeys map[int64]bool
}

type waiter struct {
	keyID   int64
	keyCap  int
	granted chan struct{}
}

// Limiter atomically acquires global and per-key execution slots under a single
// mutex. Waiters never hold either slot while waiting. Idle per-key entries
// are deleted immediately to keep memory strictly bounded.
type Limiter struct {
	cfg    ConcurrencyConfig
	OnWait func(delta int64)

	mu           sync.Mutex
	globalActive int
	perKey       map[int64]int
	waiters      []*waiter
	waiterCount  map[int64]int
}

func NewLimiter(cfg ConcurrencyConfig) *Limiter {
	if cfg.GlobalMax <= 0 {
		cfg.GlobalMax = 16
	}
	if cfg.DemoKeyMax <= 0 {
		cfg.DemoKeyMax = 2
	}
	if cfg.KeyMax <= 0 {
		cfg.KeyMax = 6
	}
	if cfg.QueueCapacity < 0 {
		cfg.QueueCapacity = 0
	}
	if cfg.QueueMaxWait <= 0 {
		cfg.QueueMaxWait = 800 * time.Millisecond
	}
	return &Limiter{
		cfg:         cfg,
		perKey:      make(map[int64]int),
		waiterCount: make(map[int64]int),
	}
}

type LimiterSnapshot struct {
	GlobalActive int
	QueueWaiting int
	TrackedKeys  int
}

func (l *Limiter) Snapshot() LimiterSnapshot {
	l.mu.Lock()
	defer l.mu.Unlock()
	return LimiterSnapshot{
		GlobalActive: l.globalActive,
		QueueWaiting: len(l.waiters),
		TrackedKeys:  len(l.perKey),
	}
}

func (l *Limiter) keyCap(isTemp bool) int {
	if isTemp {
		return l.cfg.DemoKeyMax
	}
	return l.cfg.KeyMax
}

func (l *Limiter) canQueue(keyID int64, isTemp, stream bool) bool {
	if l.cfg.QueueCapacity <= 0 || isTemp || stream {
		return false
	}
	return l.cfg.QueueAllowedKeys[keyID]
}

func (l *Limiter) canAcquireLocked(keyID int64, capForKey int) bool {
	return l.globalActive < l.cfg.GlobalMax && l.perKey[keyID] < capForKey
}

func (l *Limiter) takeLocked(keyID int64) {
	l.globalActive++
	l.perKey[keyID]++
}

func (l *Limiter) releaseLocked(keyID int64) {
	l.globalActive--
	next := l.perKey[keyID] - 1
	if next <= 0 {
		delete(l.perKey, keyID)
	} else {
		l.perKey[keyID] = next
	}
	// FIFO handoff: scan waiters and grant any waiter whose key can fit both caps.
	for i := 0; i < len(l.waiters) && l.globalActive < l.cfg.GlobalMax; {
		w := l.waiters[i]
		if l.canAcquireLocked(w.keyID, w.keyCap) {
			l.takeLocked(w.keyID)
			l.removeWaiterLocked(i)
			close(w.granted)
			continue
		}
		i++
	}
}

func (l *Limiter) removeWaiterLocked(idx int) {
	w := l.waiters[idx]
	copy(l.waiters[idx:], l.waiters[idx+1:])
	l.waiters[len(l.waiters)-1] = nil
	l.waiters = l.waiters[:len(l.waiters)-1]
	left := l.waiterCount[w.keyID] - 1
	if left <= 0 {
		delete(l.waiterCount, w.keyID)
	} else {
		l.waiterCount[w.keyID] = left
	}
}

// Acquire returns (release, waited, waitDuration, reason).
// reason is "" when granted, or one of "concurrency", "queue_full", "queue_timeout", "cancelled".
func (l *Limiter) Acquire(ctx context.Context, keyID int64, isTemp, stream bool) (func(), bool, time.Duration, string) {
	if l == nil {
		return func() {}, false, 0, ""
	}
	if ctx.Err() != nil {
		return nil, false, 0, "cancelled"
	}
	capForKey := l.keyCap(isTemp)
	makeRelease := func() func() {
		var once sync.Once
		return func() {
			once.Do(func() {
				l.mu.Lock()
				l.releaseLocked(keyID)
				l.mu.Unlock()
			})
		}
	}

	l.mu.Lock()
	if l.canAcquireLocked(keyID, capForKey) {
		l.takeLocked(keyID)
		l.mu.Unlock()
		if ctx.Err() != nil {
			makeRelease()()
			return nil, false, 0, "cancelled"
		}
		return makeRelease(), false, 0, ""
	}
	if !l.canQueue(keyID, isTemp, stream) {
		l.mu.Unlock()
		return nil, false, 0, "concurrency"
	}
	if len(l.waiters) >= l.cfg.QueueCapacity {
		l.mu.Unlock()
		return nil, false, 0, "queue_full"
	}
	w := &waiter{keyID: keyID, keyCap: capForKey, granted: make(chan struct{})}
	l.waiters = append(l.waiters, w)
	l.waiterCount[keyID]++
	l.mu.Unlock()
	if l.OnWait != nil {
		l.OnWait(1)
		defer l.OnWait(-1)
	}

	start := time.Now()
	timer := time.NewTimer(l.cfg.QueueMaxWait)
	defer timer.Stop()

	select {
	case <-w.granted:
		waited := time.Since(start)
		// Re-check cancellation right after handoff to avoid holding a slot for a dead request.
		if ctx.Err() != nil {
			makeRelease()()
			return nil, true, waited, "cancelled"
		}
		return makeRelease(), true, waited, ""
	case <-ctx.Done():
		waited := time.Since(start)
		l.mu.Lock()
		removed := l.dropWaiterLocked(w)
		if !removed {
			// Grant raced with cancellation; immediately release the granted slot.
			l.releaseLocked(keyID)
		}
		l.mu.Unlock()
		return nil, true, waited, "cancelled"
	case <-timer.C:
		waited := time.Since(start)
		l.mu.Lock()
		removed := l.dropWaiterLocked(w)
		if !removed {
			if ctx.Err() != nil {
				l.releaseLocked(keyID)
				l.mu.Unlock()
				return nil, true, waited, "cancelled"
			}
			l.mu.Unlock()
			return makeRelease(), true, waited, ""
		}
		l.mu.Unlock()
		return nil, true, waited, "queue_timeout"
	}
}

func (l *Limiter) dropWaiterLocked(target *waiter) bool {
	for i, w := range l.waiters {
		if w == target {
			l.removeWaiterLocked(i)
			return true
		}
	}
	return false
}
