package process

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
	"uuid"

	"github.com/urfave/cli/v3"
)

const (
	TokenFlag          = "token"
	AgentIDFlag        = "agent-id"
	EndpointFlag       = "endpoint"
	ClientTimeoutFlag  = "client-timeout"
	CommandTimeoutFlag = "command-timeout"
	WaitDelayFlag      = "wait-delay"
	OutputTailFlag     = "output-tail"
	DebugFlag          = "debug"
)

func Command(builder RunnerBuilder) *cli.Command {
	return &cli.Command{
		Name:      "run",
		Usage:     "Run a command and report job lifecycle events to Microsonde API",
		ArgsUsage: "-- <command> [args...]",
		Version:   "0.0.1",
		Action:    execute(builder),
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
			&cli.DurationFlag{
				Name:    CommandTimeoutFlag,
				Usage:   "Optional max runtime for the command (0 disables timeout)",
				Sources: cli.EnvVars("MICROSONDE_COMMAND_TIMEOUT"),
				Value:   0,
			},
			&cli.DurationFlag{
				Name:    WaitDelayFlag,
				Usage:   "Time to wait for I/O pipes to close after signaling the command",
				Sources: cli.EnvVars("MICROSONDE_WAIT_DELAY"),
				Value:   10 * time.Second,
			},
			&cli.StringFlag{
				Name:    OutputTailFlag,
				Usage:   "When to send output tail (on-failure, always, never)",
				Sources: cli.EnvVars("MICROSONDE_OUTPUT_TAIL"),
				Value:   string(OutputTailOnFailure),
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

func execute(builder RunnerBuilder) func(ctx context.Context, cmd *cli.Command) error {
	return func(ctx context.Context, cmd *cli.Command) error {
		args := cmd.Args().Slice()
		if len(args) == 0 {
			return fmt.Errorf("missing command to execute (pass after --)")
		}

		endpoint := strings.TrimRight(cmd.String(EndpointFlag), "/")
		if u, err := url.Parse(endpoint); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("invalid endpoint URL: %q", endpoint)
		}

		token := strings.TrimSpace(cmd.String(TokenFlag))
		if token == "" {
			return fmt.Errorf("token must not be empty")
		}

		agentID, err := uuid.Parse(cmd.String(AgentIDFlag))
		if err != nil {
			return fmt.Errorf("parse agent id: %w", err)
		}

		clientTimeout := cmd.Duration(ClientTimeoutFlag)
		if clientTimeout <= 0 {
			return fmt.Errorf("client timeout must be positive, got %s", clientTimeout)
		}

		commandTimeout := cmd.Duration(CommandTimeoutFlag)
		if commandTimeout < 0 {
			return fmt.Errorf("job timeout must not be negative, got %s", commandTimeout)
		}

		waitDelay := cmd.Duration(WaitDelayFlag)
		if waitDelay < 0 {
			return fmt.Errorf("wait delay must not be negative, got %s", waitDelay)
		}

		outputTail := OutputTailMode(cmd.String(OutputTailFlag))
		switch outputTail {
		case OutputTailOnFailure, OutputTailAlways, OutputTailNever:
		default:
			return fmt.Errorf("invalid output-tail mode %q (expected on-failure, always, or never)", outputTail)
		}

		logLevel := slog.LevelInfo
		if cmd.Bool(DebugFlag) {
			logLevel = slog.LevelDebug
		}
		logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
			Level: logLevel,
		}))

		reporter := NewHTTPReporter(&http.Client{Timeout: clientTimeout}, endpoint, token)
		cfg := Config{
			AgentID: agentID,
			//JobID:          jobID,
			ReportTimeout: clientTimeout,
			WaitDelay:     waitDelay,
			//JobTimeout:     jobTimeout,
			OutputTail:     outputTail,
			MaxOutputBytes: DefaultMaxOutputBytes,
		}

		return builder(reporter, cfg, logger).Run(ctx, args[0], args[1:]...)
	}
}
