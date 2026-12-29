package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/ekazakas/timewheel"
	"github.com/microsonde/microsonde/internal/api"
	"github.com/microsonde/microsonde/internal/api/middleware"
	"github.com/microsonde/microsonde/internal/config"
	"github.com/microsonde/microsonde/internal/logging"
	"github.com/microsonde/microsonde/internal/service"
	"github.com/microsonde/microsonde/web"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)

const (
	component = "microsonde-api"
)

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

func run(ctx context.Context, cfg *config.Config, logger *slog.Logger) (err error) {
	swagger, err := api.GetSpec()
	if err != nil {
		return fmt.Errorf("loading swagger spec: %w", err)
	}

	dbConn, err := initDB(cfg.DB)
	if err != nil {
		return fmt.Errorf("init DB: %w", err)
	}
	defer func() {
		if cErr := dbConn.Close(); cErr != nil {
			err = errors.Join(err, fmt.Errorf("close DB: %w", cErr))
		}
	}()

	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		return fmt.Errorf("connect NATS: %w", err)
	}

	js, err := jetstream.New(nc, jetstream.WithPublishAsyncErrHandler(
		func(_ jetstream.JetStream, msg *nats.Msg, err error) {
			logger.ErrorContext(ctx, "async publish failed for %s: %v", msg.Subject, err)
		},
	))
	if err != nil {
		return fmt.Errorf("connect JetStream: %w", err)
	}

	wheel := timewheel.NewTimingWheel[service.TimerPayload](time.Second, 60, time.Now())
	clock := timewheel.NewTickerClock(500 * time.Millisecond)

	out := make(chan service.TimerPayload)

	engine := timewheel.NewEngine(wheel, clock, out)

	healthSvc := service.NewHealth(dbConn)
	agentSvc := service.NewAgentService(engine, js, cfg.Alerts.Subject)

	errCh := make(chan error, 2)

	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	defer cancelWorkers()

	var workerWg sync.WaitGroup

	workerWg.Go(func() {
		if err := engine.Run(workerCtx); err != nil && !errors.Is(err, context.Canceled) {
			errCh <- fmt.Errorf("timewheel engine: %w", err)
		}
	})

	workerWg.Go(func() {
		for {
			select {
			case <-workerCtx.Done():
				for {
					select {
					case p, ok := <-out:
						if !ok {
							return
						}

						if err := agentSvc.OnExpire(workerCtx, p); err != nil {
							logger.ErrorContext(workerCtx, "service failed", logging.Error(err))
						}
					default:
						return
					}
				}
			case p, ok := <-out:
				if !ok {
					return
				}

				if err := agentSvc.OnExpire(workerCtx, p); err != nil {
					logger.ErrorContext(workerCtx, "service failed", logging.Error(err))
				}
			}
		}
	})

	strictHandler := api.NewStrictHandler(&api.StrictServer{
		HealthSvc: healthSvc,
		AgentSvc:  agentSvc,
	}, nil)

	requestLogger := middleware.RequestLogger(logger)

	mainMux := http.NewServeMux()

	mainMux.HandleFunc("GET /swagger.json", web.SwaggerJSON(swagger, logger))
	mainMux.HandleFunc("GET /docs", web.SwaggerUI(logger))
	mainMux.Handle("/", api.HandlerFromMux(strictHandler, http.NewServeMux()))

	server := http.Server{
		Addr:         cfg.Http.Address,
		Handler:      requestLogger(mainMux),
		ReadTimeout:  cfg.Http.ReadTimeout,
		WriteTimeout: cfg.Http.WriteTimeout,
		IdleTimeout:  cfg.Http.IdleTimeout,
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.Http.ShutdownTimeout)
		defer cancel()

		logger.InfoContext(ctx, "Stopping Microsonde server")

		healthSvc.Toggle(false)

		if sErr := server.Shutdown(ctx); sErr != nil {
			err = errors.Join(err, fmt.Errorf("server shutdown: %w", sErr))
		}

		logger.InfoContext(ctx, "Stopped Microsonde server")
	}()

	go func() {
		healthSvc.Toggle(true)

		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
		}
	}()

	logger.Info("Started Microsonde server", "address", cfg.Http.Address)

	select {
	case <-js.PublishAsyncComplete():
	case <-time.After(5 * time.Second):
		log.Println("timed out waiting for pending JetStream publishes")
	}

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return nil
	}
}

func initDB(cfg config.DB) (*sql.DB, error) {
	conn, err := sql.Open(string(cfg.Driver), cfg.Dsn)
	if err != nil {
		return nil, err
	}

	conn.SetMaxOpenConns(cfg.MaxOpenConns)
	conn.SetMaxIdleConns(cfg.MaxIdleConns)
	conn.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	return conn, nil
}
