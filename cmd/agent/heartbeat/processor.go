package heartbeat

import (
	"context"
	"fmt"
	"log/slog"
	"time"
	"uuid"

	"github.com/microsonde/microsonde/cmd/agent/sysinfo"
	"github.com/microsonde/microsonde/internal/api"
	"github.com/microsonde/microsonde/internal/logging"
)

type (
	Settings struct {
		AgentID        uuid.UUID
		AgentVersion   string
		DeviceMetadata *sysinfo.HostInfo
	}

	Processor struct {
		client    api.ClientWithResponsesInterface
		settings  Settings
		logger    *slog.Logger
		collector sysinfo.MetricsCollector
	}

	ProcessorBuilder func(api.ClientWithResponsesInterface, Settings, *slog.Logger, sysinfo.MetricsCollector) *Processor
)

func NewProcessor(client api.ClientWithResponsesInterface, settings Settings, logger *slog.Logger, collector sysinfo.MetricsCollector) *Processor {
	return &Processor{
		client:    client,
		settings:  settings,
		logger:    logger,
		collector: collector,
	}
}

func (p *Processor) Run(ctx context.Context, interval, gracePeriod time.Duration) error {
	timer := time.NewTimer(0)
	defer timer.Stop()

	startTime := time.Now()

	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			p.logger.DebugContext(ctx, "Processor loop exited")

			return ctx.Err()
		case <-timer.C:
			nextDelay := interval

			resp, err := p.sendHeartbeat(context.WithoutCancel(ctx), startTime, interval, gracePeriod)
			if err != nil {
				p.logger.ErrorContext(ctx, "heartbeat failed", logging.Error(err), "retry_in", nextDelay)
			} else if resp.Backoff > 0 {
				nextDelay += time.Duration(resp.Backoff)
			}

			p.logger.DebugContext(ctx, "Scheduling next heartbeat", slog.Duration("next_delay", nextDelay))

			timer.Reset(nextDelay)
		}
	}

	return ctx.Err()
}

func (p *Processor) sendHeartbeat(ctx context.Context, startTime time.Time, interval, gracePeriod time.Duration) (*api.HeartbeatResponse, error) {
	mCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()

	metrics, err := sysinfo.Collect(mCtx, sysinfo.WithCollector(p.collector))
	if err != nil {
		p.logger.WarnContext(ctx, "failed to collect system metrics", logging.Error(err))
	}

	req := api.PostV1AgentHeartbeatJSONRequestBody{
		AgentId:      p.settings.AgentID,
		AgentVersion: p.settings.AgentVersion,
		GracePeriod:  gracePeriod.Nanoseconds(),
		Interval:     interval.Nanoseconds(),
		Uptime:       new(time.Since(startTime).Nanoseconds()),
	}

	if metrics != nil {
		req.Metrics = &api.SystemMetrics{
			CpuPercent:    metrics.CPUPercent,
			MemTotalBytes: metrics.MemTotalBytes,
			MemUsedBytes:  metrics.MemUsedBytes,
		}
	}

	if p.settings.DeviceMetadata != nil {
		req.Arch = &p.settings.DeviceMetadata.Arch
		req.Os = &p.settings.DeviceMetadata.OS
		req.Hostname = &p.settings.DeviceMetadata.Hostname
	}

	resp, err := p.client.PostV1AgentHeartbeatWithResponse(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("execute request: %w", err)
	}

	if resp.JSON200 != nil {
		return resp.JSON200, nil
	}

	for _, errResp := range []*api.ErrorResponse{
		resp.JSON400,
		resp.JSON401,
		resp.JSON429,
		resp.JSON500,
	} {
		if errResp != nil && errResp.Message != "" {
			return nil, fmt.Errorf("unexpected status %s: %s", resp.Status(), errResp.Message)
		}
	}

	return nil, fmt.Errorf("unexpected status: %s", resp.Status())
}
