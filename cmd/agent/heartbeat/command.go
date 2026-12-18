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
	"github.com/microsonde/microsonde/internal/logging"
	"github.com/urfave/cli/v3"
)

const (
	TokenFlag         = "token"
	AgentIDFlag       = "agent-id"
	IntervalFlag      = "interval"
	GracePeriodFlag   = "grace-period"
	EndpointFlag      = "endpoint"
	ClientTimeoutFlag = "client-timeout"
	MetricsFlag       = "metrics"
	HostInfoFlag      = "host-info"
)

func Command(logger *slog.Logger) func(ctx context.Context, cmd *cli.Command) error {
	return func(ctx context.Context, cmd *cli.Command) error {
		agentID, err := uuid.Parse(cmd.String(AgentIDFlag))
		if err != nil {
			return fmt.Errorf("parse agent id: %w", err)
		}

		endpoint := strings.TrimRight(cmd.String(EndpointFlag), "/")
		if u, err := url.Parse(endpoint); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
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

		clientTimeout := cmd.Duration(ClientTimeoutFlag)
		if clientTimeout <= 0 {
			return fmt.Errorf("client timeout must be positive, got %s", clientTimeout)
		}

		metricsCollector := heartbeat.NoopMetrics
		if cmd.Bool(MetricsFlag) {
			metricsCollector = heartbeat.CollectGopsutilMetrics
		}

		var hostname, osName, arch *string
		if cmd.Bool(HostInfoFlag) {
			if h, err := os.Hostname(); err != nil {
				logger.WarnContext(ctx, "failed to get hostname, proceeding without it", logging.Error(err))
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
			endpoint,
			api.WithHTTPClient(&http.Client{
				Timeout: clientTimeout,
			}),
			api.WithRequestEditorFn(authEditor),
		)
		if err != nil {
			return fmt.Errorf("create api client: %w", err)
		}

		p := heartbeat.NewProcessor(apiClient, heartbeat.Metadata{
			AgentID:      agentID,
			AgentVersion: cmd.Root().Version,
			Hostname:     hostname,
			Os:           osName,
			Arch:         arch,
		}, logger, metricsCollector)

		return p.Run(ctx, interval, gracePeriod)
	}
}
