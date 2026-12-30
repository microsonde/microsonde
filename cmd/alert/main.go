package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/microsonde/microsonde/internal/config"
	"github.com/microsonde/microsonde/internal/logging"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"
)

const (
	component = "microsonde-alert"
)

type ConsumerSpec struct {
	Name            string
	Subject         string
	Handler         func(ctx context.Context, msg jetstream.Msg) error
	HandlingTimeout time.Duration
	DrainTimeout    time.Duration
}

func main() {
	cfg, err := config.LoadAlert(os.Args[1:])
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

func run(ctx context.Context, cfg *config.AlertConfig, logger *slog.Logger) error {
	nc, err := nats.Connect(cfg.Nats.Url)
	if err != nil {
		return fmt.Errorf("connect NATS: %w", err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("connect JetStream: %w", err)
	}

	st, err := js.Stream(ctx, cfg.AlertConsumer.StreamName)
	if err != nil {
		return fmt.Errorf("get stream: %w", err)
	}

	specs := []ConsumerSpec{
		{
			Name:    component,
			Subject: fmt.Sprintf("%s.alerts", cfg.AlertConsumer.SubjectPrefix),
			Handler: func(ctx context.Context, msg jetstream.Msg) error {
				logger.DebugContext(ctx, "received message", slog.String("subject", msg.Subject()))

				var pending []jetstream.PubAckFuture
				for _, ch := range cfg.NotificationChannels {
					if !ch.Enabled {
						continue
					}

					subject := fmt.Sprintf("%s.%s", cfg.NotificationPublisher.SubjectPrefix, ch.Name)

					f, err := js.PublishAsync(subject, msg.Data())
					if err != nil {
						return fmt.Errorf("publish to %s: %w", subject, err)
					}

					pending = append(pending, f)
				}

				for _, p := range pending {
					select {
					case <-p.Ok():
					case err := <-p.Err():
						return fmt.Errorf("publish to %s failed: %w", p.Msg().Subject, err)
					case <-ctx.Done():
						return fmt.Errorf("publish to %s interrupted: %w", p.Msg().Subject, ctx.Err())
					}
				}

				return nil
			},
			DrainTimeout:    cfg.NotificationConsumer.DrainTimeout,
			HandlingTimeout: cfg.NotificationConsumer.HandlingTimeout,
		},
	}

	for _, ch := range cfg.NotificationChannels {
		if !ch.Enabled {
			continue
		}

		handlingTimeout := cfg.NotificationConsumer.HandlingTimeout
		if ch.Timeout > 0 {
			handlingTimeout = ch.Timeout
		}

		specs = append(specs, ConsumerSpec{
			Name:    ch.Name,
			Subject: fmt.Sprintf("%s.%s", cfg.NotificationConsumer.SubjectPrefix, ch.Name),
			Handler: func(ctx context.Context, msg jetstream.Msg) error {
				logger.DebugContext(ctx, "received message", slog.String("subject", msg.Subject()))

				return nil
			},
			HandlingTimeout: handlingTimeout,
			DrainTimeout:    cfg.NotificationConsumer.DrainTimeout,
		})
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
		hCtx, hCancel := context.WithTimeout(context.WithoutCancel(ctx), spec.HandlingTimeout)
		defer hCancel()

		if err := spec.Handler(hCtx, msg); err != nil {
			logger.ErrorContext(hCtx, "failed to handle message",
				slog.String("consumer", spec.Name),
				slog.String("subject", msg.Subject()),
				logging.Error(err),
			)

			if err := msg.Nak(); err != nil {
				logger.ErrorContext(hCtx, "failed to nak message",
					slog.String("consumer", spec.Name),
					slog.String("subject", msg.Subject()),
					logging.Error(err),
				)
			}

			return
		}

		if err := msg.Ack(); err != nil {
			logger.ErrorContext(hCtx, "failed to ack message",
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

	dCtx, dCancel := context.WithTimeout(context.WithoutCancel(ctx), spec.DrainTimeout)
	defer dCancel()

	select {
	case <-cc.Closed():
	case <-dCtx.Done():
		logger.WarnContext(ctx, "Drain timeout reached, terminating consumer",
			slog.String("consumer", spec.Name),
		)
	}

	return nil
}
