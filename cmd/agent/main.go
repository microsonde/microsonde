package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/microsonde/microsonde/cmd/agent/heartbeat"
	"github.com/microsonde/microsonde/internal/logging"
	"github.com/urfave/cli/v3"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	if err := run(ctx, logger); err != nil && !errors.Is(err, context.Canceled) {
		logger.ErrorContext(ctx, "agent exited with error", logging.Error(err))

		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	cmd := cli.Command{
		Name:    "microsonde",
		Version: "0.0.1",
		Commands: []*cli.Command{
			{
				Name:    "heartbeat",
				Aliases: []string{"hb"},
				Usage:   "Publish heartbeat to Microsonde API",
				Action:  heartbeat.Command(logger),
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:     heartbeat.AgentIDFlag,
						Aliases:  []string{"a"},
						Usage:    "Unique identifier (UUID) for this agent",
						Sources:  cli.EnvVars("MICROSONDE_AGENT_ID"),
						Required: true,
					},
					&cli.StringFlag{
						Name:     heartbeat.TokenFlag,
						Aliases:  []string{"t"},
						Usage:    "Bearer authentication token for the Microsonde API",
						Sources:  cli.EnvVars("MICROSONDE_AGENT_TOKEN"),
						Required: true,
					},
					&cli.DurationFlag{
						Name:    heartbeat.IntervalFlag,
						Aliases: []string{"i"},
						Usage:   "Interval between heartbeats",
						Sources: cli.EnvVars("MICROSONDE_INTERVAL"),
						Value:   15 * time.Second,
					},
					&cli.DurationFlag{
						Name:    heartbeat.GracePeriodFlag,
						Aliases: []string{"g"},
						Usage:   "Grace period allowed before a heartbeat is considered missed",
						Sources: cli.EnvVars("MICROSONDE_GRACE_PERIOD"),
						Value:   60 * time.Second,
					},
					&cli.StringFlag{
						Name:    heartbeat.EndpointFlag,
						Aliases: []string{"e"},
						Usage:   "Base URL of the Microsonde API",
						Sources: cli.EnvVars("MICROSONDE_ENDPOINT"),
						Value:   "http://localhost:9119",
					},
					&cli.DurationFlag{
						Name:    heartbeat.ClientTimeoutFlag,
						Aliases: []string{"ct"},
						Usage:   "HTTP client timeout for API requests",
						Sources: cli.EnvVars("MICROSONDE_CLIENT_TIMEOUT"),
						Value:   10 * time.Second,
					},
					&cli.BoolFlag{
						Name:    heartbeat.MetricsFlag,
						Usage:   "Collect and send system metrics with each heartbeat",
						Sources: cli.EnvVars("MICROSONDE_METRICS"),
						Value:   true,
					},
					&cli.BoolFlag{
						Name:    heartbeat.HostInfoFlag,
						Usage:   "Include host information with each heartbeat",
						Sources: cli.EnvVars("MICROSONDE_HOST_INFO"),
						Value:   true,
					},
				},
			},
		},
	}

	return cmd.Run(ctx, os.Args)
}
