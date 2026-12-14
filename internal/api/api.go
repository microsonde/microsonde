package api

import (
	"context"
	"fmt"
	"time"

	"github.com/microsonde/microsonde/internal/service"
)

type StrictServer struct {
	HealthSvc *service.Health
	AgentSvc  *service.AgentService
}

const (
	minHeartbeatInterval = 5 * time.Second
	maxHeartbeatInterval = 24 * time.Hour
	minGracePeriod       = 5 * time.Second
	maxGracePeriod       = 30 * time.Second
)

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

func (s *StrictServer) PostV1AgentHeartbeat(_ context.Context, req PostV1AgentHeartbeatRequestObject) (PostV1AgentHeartbeatResponseObject, error) {
	interval := min(max(time.Duration(req.Body.Interval), minHeartbeatInterval), maxHeartbeatInterval)
	gracePeriod := min(max(time.Duration(req.Body.GracePeriod), minGracePeriod), maxGracePeriod)

	input := service.HeartbeatInput{
		AgentId:     req.Body.AgentId,
		Timeout:     interval,
		GracePeriod: gracePeriod,
	}

	if err := s.AgentSvc.Heartbeat(input); err != nil {
		return PostV1AgentHeartbeat500JSONResponse{
			Message: fmt.Sprintf("heartbeat failed: %v", err),
		}, nil
	}

	return PostV1AgentHeartbeat200JSONResponse{
		Backoff: 0,
	}, nil
}

//func (s *StrictServer) PostV1AgentJobsIdEvents(ctx context.Context, req PostV1AgentJobsIdEventsRequestObject) (PostV1AgentJobsIdEventsResponseObject, error) {
//	return nil, nil
//}
