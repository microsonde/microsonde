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
	"github.com/urfave/cli/v3"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	if err := run(ctx, logger); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("agent exited with error", "err", err)

		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	cmd := cli.Command{
		Name: "microsonde",
		Commands: []*cli.Command{
			{
				Name:    "heartbeat",
				Version: "0.0.1",
				Aliases: []string{"hb"},
				Usage:   "publish heartbeat",
				Action:  heartbeat.Command(logger),
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:     heartbeat.AgentIDFlag,
						Aliases:  []string{"a"},
						Sources:  cli.EnvVars("MICROSONDE_AGENT_ID"),
						Required: true,
					},
					&cli.StringFlag{
						Name:     heartbeat.TokenFlag,
						Aliases:  []string{"t"},
						Sources:  cli.EnvVars("MICROSONDE_AGENT_TOKEN"),
						Required: true,
					},
					&cli.DurationFlag{
						Name:    heartbeat.IntervalFlag,
						Aliases: []string{"i"},
						Value:   15 * time.Second,
					},
					&cli.DurationFlag{
						Name:    heartbeat.GracePeriodFlag,
						Aliases: []string{"g"},
						Value:   5 * time.Second,
					},
					&cli.StringFlag{
						Name:    heartbeat.EndpointFlag,
						Aliases: []string{"e"},
						Value:   "http://localhost:9119",
					},
					&cli.DurationFlag{
						Name:    heartbeat.ClientTimeoutFlag,
						Aliases: []string{"ct"},
						Value:   5 * time.Second,
					},
					&cli.BoolFlag{
						Name:  heartbeat.NoMetricsFlag,
						Value: false,
					},
					&cli.BoolFlag{
						Name:  heartbeat.AnonymousFlag,
						Value: false,
					},
				},
			},
		},
	}

	return cmd.Run(ctx, os.Args)
}
