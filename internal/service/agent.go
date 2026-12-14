package service

import (
	"fmt"
	"sync"
	"time"
	"uuid"

	"github.com/ekazakas/timewheel"
)

type (
	TimerPayload struct {
		AgentID    uuid.UUID
		Generation uint64
	}

	AgentService struct {
		engine  *timewheel.Engine[TimerPayload]
		entries map[uuid.UUID]agentEntry
		mu      sync.Mutex
	}

	HeartbeatInput struct {
		AgentId     uuid.UUID
		Timeout     time.Duration
		GracePeriod time.Duration
	}

	agentEntry struct {
		handle     int32
		generation uint64
	}
)

func NewAgentService(engine *timewheel.Engine[TimerPayload]) *AgentService {
	return &AgentService{
		engine:  engine,
		entries: make(map[uuid.UUID]agentEntry),
	}
}

func (a *AgentService) Heartbeat(input HeartbeatInput) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	entry, exists := a.entries[input.AgentId]
	if !exists {
		entry.handle = timewheel.NullIndex
	}

	nextGen := entry.generation + 1

	a.entries[input.AgentId] = agentEntry{
		handle: a.engine.Reschedule(entry.handle, input.Timeout+input.GracePeriod, TimerPayload{
			AgentID:    input.AgentId,
			Generation: nextGen,
		}),
		generation: nextGen,
	}

	return nil
}

func (a *AgentService) OnExpire(payload TimerPayload) {
	a.mu.Lock()
	defer a.mu.Unlock()

	entry, exists := a.entries[payload.AgentID]
	if !exists || entry.generation != payload.Generation {
		return
	}

	delete(a.entries, payload.AgentID)

	fmt.Println("ALARM!")
}
