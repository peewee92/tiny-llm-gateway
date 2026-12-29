package upstream

import (
	"sync"
	"time"
)

// BreakerState is a fixed low-cardinality state enum for metrics and inspection.
type BreakerState string

const (
	StateClosed   BreakerState = "closed"
	StateOpen     BreakerState = "open"
	StateHalfOpen BreakerState = "half_open"
)

type BreakerConfig struct {
	Enabled          bool
	FailureThreshold int
	Cooldown         time.Duration
	Now              func() time.Time
}

// Breaker is a single-node, per-upstream circuit breaker with generation
// fencing and single real-business half-open probe semantics.
// Client cancellations, 4xx, 429, mock injections, and mid-stream disconnects
// must never be passed to RecordFailure.
type Breaker struct {
	cfg BreakerConfig
	now func() time.Time

	mu            sync.Mutex
	state         BreakerState
	generation    uint64
	consecutive   int
	openUntil     time.Time
	probeInFlight bool
	observed429   int64
	trips         int64
}

func NewBreaker(cfg BreakerConfig) *Breaker {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 15 * time.Second
	}
	clock := cfg.Now
	if clock == nil {
		clock = time.Now
	}
	return &Breaker{
		cfg:   cfg,
		now:   clock,
		state: StateClosed,
	}
}

type BreakerSnapshot struct {
	Enabled       bool
	State         BreakerState
	Generation    uint64
	Consecutive   int
	ProbeInFlight bool
	Observed429   int64
	Trips         int64
}

func (b *Breaker) Snapshot() BreakerSnapshot {
	if b == nil {
		return BreakerSnapshot{State: StateClosed}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return BreakerSnapshot{
		Enabled:       b.cfg.Enabled,
		State:         b.state,
		Generation:    b.generation,
		Consecutive:   b.consecutive,
		ProbeInFlight: b.probeInFlight,
		Observed429:   b.observed429,
		Trips:         b.trips,
	}
}

// Enabled reports whether circuit breaker gating is turned on.
func (b *Breaker) Enabled() bool {
	return b != nil && b.cfg.Enabled
}

// Allow checks whether a request may be routed to this upstream.
// Returns (generation, isProbe, retryAfterSeconds, allowed).
func (b *Breaker) Allow() (uint64, bool, int64, bool) {
	if b == nil || !b.cfg.Enabled {
		return 0, false, 0, true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case StateClosed:
		return b.generation, false, 0, true
	case StateHalfOpen:
		return 0, false, 1, false
	case StateOpen:
		now := b.now()
		if now.Before(b.openUntil) {
			rem := b.openUntil.Sub(now)
			secs := int64((rem + time.Second - 1) / time.Second)
			if secs < 1 {
				secs = 1
			}
			return 0, false, secs, false
		}
		b.state = StateHalfOpen
		b.generation++
		b.probeInFlight = true
		return b.generation, true, 0, true
	default:
		return b.generation, false, 0, true
	}
}

// ReleaseProbe frees an unused half-open probe slot (e.g. cancelled, 402, daily quota exhausted)
// so another real request may probe immediately. Stale generations are ignored.
func (b *Breaker) ReleaseProbe(gen uint64) {
	if b == nil || !b.cfg.Enabled {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == StateHalfOpen && b.probeInFlight && b.generation == gen {
		b.state = StateOpen
		b.probeInFlight = false
		b.openUntil = b.now()
		b.generation++
	}
}

// RecordSuccess ignores stale generations and closes the breaker on a successful probe.
func (b *Breaker) RecordSuccess(gen uint64) {
	if b == nil || !b.cfg.Enabled {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if gen != b.generation {
		return
	}
	b.consecutive = 0
	if b.state == StateHalfOpen {
		b.state = StateClosed
		b.probeInFlight = false
		b.generation++
	}
}

// RecordFailure records an attributable upstream failure (5xx, connect/TLS error,
// or pre-first-event timeout). Stale generations are ignored.
// Returns true when this call transitioned the breaker into StateOpen.
func (b *Breaker) RecordFailure(gen uint64) bool {
	if b == nil || !b.cfg.Enabled {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if gen != b.generation {
		return false
	}
	if b.state == StateHalfOpen {
		b.state = StateOpen
		b.probeInFlight = false
		b.openUntil = b.now().Add(b.cfg.Cooldown)
		b.trips++
		b.generation++
		return true
	}
	if b.state == StateClosed {
		b.consecutive++
		if b.consecutive >= b.cfg.FailureThreshold {
			b.state = StateOpen
			b.consecutive = 0
			b.openUntil = b.now().Add(b.cfg.Cooldown)
			b.trips++
			b.generation++
			return true
		}
	}
	return false
}

// RecordRateLimit429 observes upstream 429 responses without tripping the breaker.
func (b *Breaker) RecordRateLimit429() {
	if b == nil || !b.cfg.Enabled {
		return
	}
	b.mu.Lock()
	b.observed429++
	b.mu.Unlock()
}
