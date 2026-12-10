package service

import (
	"sync"
	"time"

	"github.com/ekazakas/timewheel"
)

type AgentService struct {
	engine  *timewheel.Engine[int]
	handles map[int]int32
	mu      sync.Mutex
}

func NewAgentService(engine *timewheel.Engine[int]) *AgentService {
	return &AgentService{
		engine:  engine,
		handles: make(map[int]int32),
	}
}

func (a *AgentService) Heartbeat() error {
	agentID := 1
	timeout := time.Second * 10

	a.mu.Lock()
	defer a.mu.Unlock()

	handle, exists := a.handles[agentID]
	if !exists {
		handle = timewheel.NullIndex
	}

	a.handles[agentID] = a.engine.Reschedule(handle, timeout, agentID)

	return nil
}
