package service

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"
	"uuid"

	"github.com/ekazakas/timewheel"
	"github.com/nats-io/nats.go/jetstream"
)

type (
	TimerPayload struct {
		AgentID    uuid.UUID
		Generation uint64
	}

	AgentService struct {
		engine  *timewheel.Engine[TimerPayload]
		js      jetstream.JetStream
		subject string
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

func NewAgentService(engine *timewheel.Engine[TimerPayload], js jetstream.JetStream, subject string) *AgentService {
	return &AgentService{
		engine:  engine,
		js:      js,
		subject: subject,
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

func (a *AgentService) OnExpire(ctx context.Context, payload TimerPayload) error {
	if !a.removeEntry(payload) {
		return nil
	}

	if err := a.sendAlert(ctx, payload); err != nil {
		return err
	}

	return nil
}

func (a *AgentService) removeEntry(payload TimerPayload) bool {
	a.mu.Lock()
	defer a.mu.Unlock()

	entry, exists := a.entries[payload.AgentID]
	if !exists || entry.generation != payload.Generation {
		return false
	}

	delete(a.entries, payload.AgentID)

	return true
}

func (a *AgentService) sendAlert(ctx context.Context, payload TimerPayload) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}

	if _, err := a.js.PublishAsync(
		a.subject,
		data,
		jetstream.WithMsgID(fmt.Sprintf("%s-%d", payload.AgentID, payload.Generation)),
	); err != nil {
		return fmt.Errorf("publish async: %w", err)
	}

	return nil
}
