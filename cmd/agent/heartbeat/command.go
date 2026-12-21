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
	MetricsFlag       = "metrics"
	HostInfoFlag      = "host-info"
	DebugFlag         = "debug"
)

func Command(builder ProcessorBuilder) func(ctx context.Context, cmd *cli.Command) error {
	return func(ctx context.Context, cmd *cli.Command) error {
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

		metricsCollector := NoopMetrics
		if cmd.Bool(MetricsFlag) {
			metricsCollector = CollectGopsutilMetrics
		}

		authEditor := func(_ context.Context, req *http.Request) error {
			req.Header.Set("Authorization", "Bearer "+cmd.String(TokenFlag))

			return nil
		}

		client, err := api.NewClientWithResponses(
			endpoint,
			api.WithHTTPClient(&http.Client{
				Timeout: clientTimeout,
			}),
			api.WithRequestEditorFn(authEditor),
		)
		if err != nil {
			return fmt.Errorf("create api client: %w", err)
		}

		cfg, err := buildConfig(cmd)
		if err != nil {
			return fmt.Errorf("build config: %w", err)
		}

		logLevel := slog.LevelInfo
		if cmd.Bool(DebugFlag) {
			logLevel = slog.LevelDebug
		}

		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
			Level: logLevel,
		}))

		return builder(client, *cfg, logger, metricsCollector).
			Run(ctx, interval, gracePeriod)
	}
}

func buildConfig(cmd *cli.Command) (*Config, error) {
	agentID, err := uuid.Parse(cmd.String(AgentIDFlag))
	if err != nil {
		return nil, fmt.Errorf("parse agent id: %w", err)
	}

	var hostname, osn, arch *string
	if cmd.Bool(HostInfoFlag) {
		if h, err := os.Hostname(); err != nil {
			return nil, fmt.Errorf("get hostname: %w", err)
		} else {
			hostname = &h
		}

		osn = new(runtime.GOOS)
		arch = new(runtime.GOARCH)
	}

	return &Config{
		AgentID:      agentID,
		AgentVersion: cmd.Root().Version,
		Hostname:     hostname,
		Os:           osn,
		Arch:         arch,
	}, nil
}
