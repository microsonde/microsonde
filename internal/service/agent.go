package service

type AgentService struct {
}

func NewAgentService() *AgentService {
	return &AgentService{}
}

func (a *AgentService) Heartbeat() {}
