package heartbeat

import (
	"context"
	"fmt"
	"log/slog"
	"time"
	"uuid"

	"github.com/microsonde/microsonde/internal/api"
	"github.com/microsonde/microsonde/internal/logging"
)

type (
	Config struct {
		AgentID      uuid.UUID
		AgentVersion string
		Hostname     *string
		Os           *string
		Arch         *string
	}

	Processor struct {
		client           api.ClientWithResponsesInterface
		config           Config
		logger           *slog.Logger
		metricsCollector MetricsCollectorFunc
	}

	ProcessorBuilder func(api.ClientWithResponsesInterface, Config, *slog.Logger, MetricsCollectorFunc) *Processor
)

func NewProcessor(client api.ClientWithResponsesInterface, config Config, logger *slog.Logger, metricsCollector MetricsCollectorFunc) *Processor {
	return &Processor{
		client:           client,
		config:           config,
		logger:           logger,
		metricsCollector: metricsCollector,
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

	metrics, err := p.metricsCollector(mCtx)
	if err != nil {
		p.logger.WarnContext(ctx, "failed to collect system metrics", logging.Error(err))
	}

	resp, err := p.client.PostV1AgentHeartbeatWithResponse(ctx, api.PostV1AgentHeartbeatJSONRequestBody{
		AgentId:      p.config.AgentID,
		AgentVersion: p.config.AgentVersion,
		Arch:         p.config.Arch,
		GracePeriod:  gracePeriod.Nanoseconds(),
		Hostname:     p.config.Hostname,
		Interval:     interval.Nanoseconds(),
		Metrics:      metrics,
		Os:           p.config.Os,
		Uptime:       new(time.Since(startTime).Nanoseconds()),
	})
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
