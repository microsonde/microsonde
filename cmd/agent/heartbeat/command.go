package heartbeat

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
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

		endpoint := strings.TrimRight(cmd.String(EndpointFlag), "/")
		if u, err := url.Parse(endpoint); err != nil || u.Scheme == "" {
			return fmt.Errorf("invalid endpoint URL: %q", endpoint)
		}

		interval := cmd.Duration(IntervalFlag)
		if interval <= 0 {
			return fmt.Errorf("interval must be positive, got %s", interval)
		}

		gracePeriod := cmd.Duration(GracePeriodFlag)
		if gracePeriod <= 0 {
			return fmt.Errorf("grace period must be positive, got %s", gracePeriod)
		}

		metricsCollector := heartbeat.CollectGopsutilMetrics
		if cmd.Bool(NoMetricsFlag) {
			metricsCollector = heartbeat.NoopMetrics
		}

		var hostname, osName, arch *string
		if !cmd.Bool(AnonymousFlag) {
			if h, err := os.Hostname(); err != nil {
				logger.WarnContext(ctx, "failed to get hostname, proceeding without it", "err", err)
			} else {
				hostname = &h
			}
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
			AgentVersion: cmd.Version,
			Hostname:     hostname,
			Os:           osName,
			Arch:         arch,
		}, logger, metricsCollector)

		return p.Run(ctx, interval, gracePeriod)
	}
}
