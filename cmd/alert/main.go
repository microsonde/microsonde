package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/microsonde/microsonde/internal/config"
	"github.com/microsonde/microsonde/internal/logging"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"
)

const (
	component = "microsonde-alert"
	stream    = "MICROSONDE_ALERT"
)

type ConsumerSpec struct {
	Name    string
	Subject string
	Handler func(ctx context.Context, msg jetstream.Msg) error
}

func main() {
	cfg, err := config.Load(os.Args[1:])
	if err != nil {
		panic(err)
	}

	logger := logging.New(component, cfg.Logging)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if err := run(ctx, cfg, logger); err != nil {
		logger.ErrorContext(ctx, "service failed", logging.Error(err))
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	nc, err := nats.Connect(cfg.Nats.Url)
	if err != nil {
		return fmt.Errorf("connect NATS: %w", err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("connect JetStream: %w", err)
	}

	st, err := js.Stream(ctx, stream)
	if err != nil {
		return fmt.Errorf("get stream: %w", err)
	}

	specs := []ConsumerSpec{
		{
			Name:    component,
			Subject: "microsonde.>",
			Handler: func(ctx context.Context, msg jetstream.Msg) error {
				logger.DebugContext(ctx, "received message",
					slog.String("subject", msg.Subject()),
					slog.String("data", string(msg.Data())),
				)

				channels := []string{"email", "slack"}
				for _, ch := range channels {
					subject := fmt.Sprintf("notify.%s", ch)

					if _, err := js.Publish(ctx, subject, msg.Data()); err != nil {
						return fmt.Errorf("republish to %s: %w", ch, err)
					}
				}

				return nil
			},
		},
		{
			Name:    "notify-email",
			Subject: "notify.email",
			Handler: func(ctx context.Context, msg jetstream.Msg) error {
				logger.InfoContext(ctx, "sending email", slog.String("data", string(msg.Data())))
				// return sendEmail(ctx, msg.Data())
				return nil
			},
		},
		{
			Name:    "notify-slack",
			Subject: "notify.slack",
			Handler: func(ctx context.Context, msg jetstream.Msg) error {
				logger.InfoContext(ctx, "sending slack message", slog.String("data", string(msg.Data())))
				// return sendSlack(ctx, msg.Data())
				return nil
			},
		},
	}

	g, gCtx := errgroup.WithContext(ctx)

	for _, spec := range specs {
		g.Go(func() error {
			return runConsumer(gCtx, st, spec, logger)
		})
	}

	if err := g.Wait(); err != nil {
		return fmt.Errorf("consumer group failed: %w", err)
	}

	logger.InfoContext(ctx, "shutting down")

	return nil
}

func runConsumer(ctx context.Context, stream jetstream.Stream, spec ConsumerSpec, logger *slog.Logger) error {
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       spec.Name,
		FilterSubject: spec.Subject,
		AckPolicy:     jetstream.AckExplicitPolicy,
	})
	if err != nil {
		return fmt.Errorf("create consumer %s: %w", spec.Name, err)
	}

	cc, err := cons.Consume(func(msg jetstream.Msg) {
		if err := spec.Handler(ctx, msg); err != nil {
			logger.ErrorContext(ctx, "failed to handle message",
				slog.String("consumer", spec.Name),
				slog.String("subject", msg.Subject()),
				logging.Error(err),
			)

			if err := msg.Nak(); err != nil {
				logger.ErrorContext(ctx, "failed to nak message",
					slog.String("consumer", spec.Name),
					slog.String("subject", msg.Subject()),
					logging.Error(err),
				)
			}

			return
		}

		if err := msg.Ack(); err != nil {
			logger.ErrorContext(ctx, "failed to ack message",
				slog.String("consumer", spec.Name),
				logging.Error(err),
			)
		}
	})
	if err != nil {
		return fmt.Errorf("consume %s: %w", spec.Name, err)
	}

	logger.InfoContext(ctx, "consumer started",
		slog.String("consumer", spec.Name),
		slog.String("subject", spec.Subject),
	)

	<-ctx.Done()

	logger.InfoContext(ctx, "draining consumer", slog.String("consumer", spec.Name))

	cc.Drain()

	return nil
}
