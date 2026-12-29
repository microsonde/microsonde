package main

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"

	"github.com/microsonde/microsonde/cmd/agent/heartbeat"
	"github.com/microsonde/microsonde/cmd/agent/process"
	"github.com/microsonde/microsonde/cmd/agent/sysinfo"
	"github.com/urfave/cli/v3"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		panic(err)
	}
}

func run(ctx context.Context) error {
	cmd := cli.Command{
		Name:    "microsonde",
		Version: "0.0.1",
		Commands: []*cli.Command{
			heartbeat.Command(heartbeat.NewProcessor),
			process.Command(process.NewRunner),
			sysinfo.Command(),
		},
	}

	return cmd.Run(ctx, os.Args)
}
