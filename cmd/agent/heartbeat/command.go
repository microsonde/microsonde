package heartbeat

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"strings"
	"uuid"

	"github.com/microsonde/microsonde/internal/agent/heartbeat"
	"github.com/microsonde/microsonde/internal/api"
	"github.com/urfave/cli/v3"
)

const (
	TokenFlag         = "token"
	AgentIDFlag       = "agent-id"
	IntervalFlag      = "interval"
	GracePeriodFlag   = "grace-period"
	EndpointFlag      = "endpoint"
	ClientTimeoutFlag = "client-timeout"
	NoMetricsFlag     = "no-metrics"
	AnonymousFlag     = "anonymous"
)

func Command(logger *slog.Logger) func(ctx context.Context, cmd *cli.Command) error {
	return func(ctx context.Context, cmd *cli.Command) error {
		agentID, err := uuid.Parse(cmd.String(AgentIDFlag))
		if err != nil {
			return fmt.Errorf("parse agent id: %w", err)
		}

		metricsCollector := heartbeat.CollectGopsutilMetrics
		if cmd.Bool(NoMetricsFlag) {
			metricsCollector = heartbeat.NoopMetrics
		}

		var hostname, osName, arch *string
		if !cmd.Bool(AnonymousFlag) {
			h, err := os.Hostname()
			if err != nil {
				return fmt.Errorf("get hostname: %w", err)
			}

			hostname = &h
			osName = new(runtime.GOOS)
			arch = new(runtime.GOARCH)
		}

		authEditor := func(_ context.Context, req *http.Request) error {
			req.Header.Set("Authorization", "Bearer "+cmd.String(TokenFlag))

			return nil
		}

		apiClient, err := api.NewClientWithResponses(
			strings.TrimRight(cmd.String(EndpointFlag), "/"),
			api.WithHTTPClient(&http.Client{
				Timeout: cmd.Duration(ClientTimeoutFlag),
			}),
			api.WithRequestEditorFn(authEditor),
		)
		if err != nil {
			return fmt.Errorf("create api client: %w", err)
		}

		p := heartbeat.NewProcessor(apiClient, heartbeat.Metadata{
			AgentID:      agentID,
			Token:        cmd.String(TokenFlag),
			AgentVersion: cmd.Version,
			Hostname:     hostname,
			Os:           osName,
			Arch:         arch,
		}, logger, metricsCollector)

		interval := cmd.Duration(IntervalFlag)
		if interval <= 0 {
			return fmt.Errorf("interval must be positive, got %s", interval)
		}

		gracePeriod := cmd.Duration(GracePeriodFlag)
		if gracePeriod <= 0 {
			return fmt.Errorf("grace period must be positive, got %s", interval)
		}

		return p.Run(ctx, interval, gracePeriod)
	}
}
