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
	"time"
	"uuid"

	"github.com/microsonde/microsonde/cmd/agent/sysinfo"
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

func Command(builder ProcessorBuilder) *cli.Command {
	return &cli.Command{
		Name:    "heartbeat",
		Aliases: []string{"hb"},
		Usage:   "Publish heartbeat to Microsonde API",
		Action:  execute(builder),
		Version: "0.0.1",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     AgentIDFlag,
				Aliases:  []string{"a"},
				Usage:    "Unique identifier (UUID) for this agent",
				Sources:  cli.EnvVars("MICROSONDE_AGENT_ID"),
				Required: true,
			},
			&cli.StringFlag{
				Name:     TokenFlag,
				Aliases:  []string{"t"},
				Usage:    "Bearer authentication token for the Microsonde API",
				Sources:  cli.EnvVars("MICROSONDE_AGENT_TOKEN"),
				Required: true,
			},
			&cli.DurationFlag{
				Name:    IntervalFlag,
				Aliases: []string{"i"},
				Usage:   "Interval between heartbeats",
				Sources: cli.EnvVars("MICROSONDE_INTERVAL"),
				Value:   15 * time.Second,
			},
			&cli.DurationFlag{
				Name:    GracePeriodFlag,
				Aliases: []string{"g"},
				Usage:   "Grace period allowed before a heartbeat is considered missed",
				Sources: cli.EnvVars("MICROSONDE_GRACE_PERIOD"),
				Value:   60 * time.Second,
			},
			&cli.StringFlag{
				Name:    EndpointFlag,
				Aliases: []string{"e"},
				Usage:   "Base URL of the Microsonde API",
				Sources: cli.EnvVars("MICROSONDE_ENDPOINT"),
				Value:   "http://localhost:9119",
			},
			&cli.DurationFlag{
				Name:    ClientTimeoutFlag,
				Aliases: []string{"ct"},
				Usage:   "HTTP client timeout for API requests",
				Sources: cli.EnvVars("MICROSONDE_CLIENT_TIMEOUT"),
				Value:   10 * time.Second,
			},
			&cli.BoolFlag{
				Name:    MetricsFlag,
				Usage:   "Collect and send system metrics with each heartbeat",
				Sources: cli.EnvVars("MICROSONDE_METRICS"),
				Value:   true,
			},
			&cli.BoolFlag{
				Name:    HostInfoFlag,
				Usage:   "Include host information with each heartbeat",
				Sources: cli.EnvVars("MICROSONDE_HOST_INFO"),
				Value:   true,
			},
			&cli.BoolFlag{
				Name:    DebugFlag,
				Usage:   "Debug log level",
				Sources: cli.EnvVars("MICROSONDE_DEBUG"),
				Value:   false,
			},
		},
	}
}

func execute(builder ProcessorBuilder) func(ctx context.Context, cmd *cli.Command) error {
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

		metricsCollector := sysinfo.NoopMetrics
		if cmd.Bool(MetricsFlag) {
			metricsCollector = sysinfo.GopsutilMetrics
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

func buildConfig(cmd *cli.Command) (*Settings, error) {
	agentID, err := uuid.Parse(cmd.String(AgentIDFlag))
	if err != nil {
		return nil, fmt.Errorf("parse agent id: %w", err)
	}

	var d *sysinfo.HostInfo
	if cmd.Bool(HostInfoFlag) {
		h, err := os.Hostname()
		if err != nil {
			return nil, fmt.Errorf("get hostname: %w", err)
		}

		d = &sysinfo.HostInfo{
			Hostname: h,
			OS:       runtime.GOOS,
			Arch:     runtime.GOARCH,
		}
	}

	return &Settings{
		AgentID:        agentID,
		AgentVersion:   cmd.Version,
		DeviceMetadata: d,
	}, nil
}
