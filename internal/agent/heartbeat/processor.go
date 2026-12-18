package heartbeat

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"uuid"

	"github.com/microsonde/microsonde/internal/api"
	"github.com/microsonde/microsonde/internal/logging"
)

type (
	Metadata struct {
		AgentID      uuid.UUID
		AgentVersion string
		Hostname     *string
		Os           *string
		Arch         *string
	}

	Processor struct {
		client           api.ClientWithResponsesInterface
		metadata         Metadata
		logger           *slog.Logger
		metricsCollector MetricsCollectorFunc
	}
)

func NewProcessor(client api.ClientWithResponsesInterface, metadata Metadata, logger *slog.Logger, metricsCollector MetricsCollectorFunc) *Processor {
	return &Processor{
		client:           client,
		metadata:         metadata,
		logger:           logger,
		metricsCollector: metricsCollector,
	}
}

func (p *Processor) Run(ctx context.Context, interval, gracePeriod time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	timer := time.NewTimer(0)
	defer timer.Stop()

	startTime := time.Now()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			nextDelay := interval

			resp, err := p.sendHeartbeat(ctx, startTime, interval, gracePeriod)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return err
				}

				p.logger.ErrorContext(ctx, "heartbeat failed", logging.Error(err), "retry_in", nextDelay)
			} else if resp.Backoff > 0 {
				nextDelay += time.Duration(resp.Backoff)
			}

			timer.Reset(nextDelay)
		}
	}
}

func (p *Processor) sendHeartbeat(ctx context.Context, startTime time.Time, interval, gracePeriod time.Duration) (*api.HeartbeatResponse, error) {
	mCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()

	metrics, err := p.metricsCollector(mCtx)
	if err != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		p.logger.WarnContext(ctx, "failed to collect system metrics", logging.Error(err))
	}

	resp, err := p.client.PostV1AgentHeartbeatWithResponse(ctx, api.PostV1AgentHeartbeatJSONRequestBody{
		AgentId:      p.metadata.AgentID,
		AgentVersion: p.metadata.AgentVersion,
		Arch:         p.metadata.Arch,
		GracePeriod:  gracePeriod.Nanoseconds(),
		Hostname:     p.metadata.Hostname,
		Interval:     interval.Nanoseconds(),
		Metrics:      metrics,
		Os:           p.metadata.Os,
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
