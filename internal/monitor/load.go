package monitor

import (
	"context"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

type loadState int

const (
	stateHealthy loadState = iota
	stateElevated
	stateCritical
)

type LoadMonitor struct {
	inflight    atomic.Int64
	baseBackoff atomic.Int64

	maxCapacity float64
	alpha       float64

	ewma        float64
	state       loadState
	pending     loadState
	pendingTime time.Time
}

func NewLoadMonitor(maxCapacity int64) *LoadMonitor {
	return &LoadMonitor{
		maxCapacity: float64(maxCapacity),
		alpha:       0.2,
		state:       stateHealthy,
		pending:     stateHealthy,
	}
}

func (m *LoadMonitor) TrackInflight(delta int64) {
	m.inflight.Add(delta)
}

func (m *LoadMonitor) Run(ctx context.Context) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			m.sample(now)
		}
	}
}

func (m *LoadMonitor) sample(now time.Time) {
	rawRatio := float64(m.inflight.Load()) / m.maxCapacity
	m.ewma = (m.alpha * rawRatio) + ((1 - m.alpha) * m.ewma)

	target := m.evaluateTargetState(m.ewma)
	if target == m.state {
		m.pending = m.state
		return
	}

	if target != m.pending {
		m.pending = target
		m.pendingTime = now
		return
	}

	requiredDwell := 2 * time.Second
	if target < m.state {
		requiredDwell = 5 * time.Second
	}

	if now.Sub(m.pendingTime) >= requiredDwell {
		m.state = target
		m.baseBackoff.Store(int64(backoffForState(target)))
	}
}

func (m *LoadMonitor) evaluateTargetState(ratio float64) loadState {
	switch m.state {
	case stateHealthy:
		if ratio >= 0.90 {
			return stateCritical
		}

		if ratio >= 0.75 {
			return stateElevated
		}

		return stateHealthy

	case stateElevated:
		if ratio >= 0.90 {
			return stateCritical
		}

		if ratio <= 0.60 {
			return stateHealthy
		}

		return stateElevated

	case stateCritical:
		if ratio <= 0.60 {
			return stateHealthy
		}

		if ratio <= 0.75 {
			return stateElevated
		}

		return stateCritical

	default:
		return stateHealthy
	}
}

func backoffForState(s loadState) time.Duration {
	switch s {
	case stateElevated:
		return 20 * time.Second
	case stateCritical:
		return 60 * time.Second
	default:
		return 0
	}
}

func (m *LoadMonitor) Backoff() *int64 {
	base := m.baseBackoff.Load()
	if base <= 0 {
		return nil
	}

	jitter := rand.Int64N(base / 2)
	total := base + jitter

	return &total
}
