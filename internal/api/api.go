package api

import (
	"context"
	"fmt"

	"github.com/microsonde/microsonde/internal/service"
)

type StrictServer struct {
	HealthSvc *service.Health
	AgentSvc  *service.AgentService
}

func (s *StrictServer) GetHealthLive(_ context.Context, _ GetHealthLiveRequestObject) (GetHealthLiveResponseObject, error) {
	if err := s.HealthSvc.Live(); err != nil {
		return GetHealthLive503JSONResponse{
			Message: fmt.Sprintf("liveness check failed: %v", err),
		}, nil
	}

	return GetHealthLive200Response{}, nil
}

func (s *StrictServer) GetHealthReady(ctx context.Context, _ GetHealthReadyRequestObject) (GetHealthReadyResponseObject, error) {
	if err := s.HealthSvc.Ready(ctx); err != nil {
		return GetHealthReady503JSONResponse{
			Message: fmt.Sprintf("readiness check failed: %v", err),
		}, nil
	}

	return GetHealthReady200Response{}, nil
}

func (s *StrictServer) PostV1AgentHeartbeat(ctx context.Context, req PostV1AgentHeartbeatRequestObject) (PostV1AgentHeartbeatResponseObject, error) {
	return nil, fmt.Errorf("not implemented")
}
