package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/ekazakas/timewheel"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/microsonde/microsonde/internal/api"
	"github.com/microsonde/microsonde/internal/api/middleware"
	"github.com/microsonde/microsonde/internal/config"
	"github.com/microsonde/microsonde/internal/logging"
	"github.com/microsonde/microsonde/internal/service"
	"github.com/microsonde/microsonde/web"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	_ "modernc.org/sqlite"
)

const (
	component = "microsonde-api"
)

func main() {
	cfg, err := config.LoadAPI(os.Args[1:])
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

func run(ctx context.Context, cfg *config.APIConfig, logger *slog.Logger) (err error) {
	swagger, err := api.GetSpec()
	if err != nil {
		return fmt.Errorf("loading swagger spec: %w", err)
	}

	dbConn, err := initDB(cfg.DBClient)
	if err != nil {
		return fmt.Errorf("init DB: %w", err)
	}
	defer func() {
		logger.DebugContext(ctx, "Closing DB connection")

		if cErr := dbConn.Close(); cErr != nil {
			err = errors.Join(err, fmt.Errorf("close DB: %w", cErr))
		}

		logger.DebugContext(ctx, "Closed DB connection")
	}()

	nc, err := nats.Connect(cfg.NatsClient.Url)
	if err != nil {
		return fmt.Errorf("connect NATS: %w", err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc, jetstream.WithPublishAsyncErrHandler(
		func(_ jetstream.JetStream, msg *nats.Msg, err error) {
			logger.ErrorContext(ctx, "async publish failed",
				slog.String("subject", msg.Subject),
				logging.Error(err),
			)
		},
	))
	if err != nil {
		return fmt.Errorf("connect JetStream: %w", err)
	}
	defer func() {
		logger.DebugContext(ctx, "Flushing JetStream messages")

		sCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.AlertPublisher.ShutdownTimeout)
		defer cancel()

		select {
		case <-js.PublishAsyncComplete():
			logger.DebugContext(ctx, "Flushed JetStream messages")
		case <-sCtx.Done():
			err = errors.Join(err, fmt.Errorf("shutdown NATS: %w", sCtx.Err()))
		}
	}()

	wheel := timewheel.NewTimingWheel[service.TimerPayload](time.Second, 60, time.Now())
	clock := timewheel.NewTickerClock(500 * time.Millisecond)

	out := make(chan service.TimerPayload)

	engine := timewheel.NewEngine(wheel, clock, out)

	healthSvc := service.NewHealth(dbConn)
	agentSvc := service.NewAgentService(engine, js, cfg.AlertPublisher.SubjectPrefix)

	errCh := make(chan error, 2)

	strictHandler := api.NewStrictHandler(&api.StrictServer{
		HealthSvc: healthSvc,
		AgentSvc:  agentSvc,
	}, nil)

	requestLogger := middleware.RequestLogger(logger)

	mainMux := http.NewServeMux()

	mainMux.HandleFunc("GET /swagger.json", web.SwaggerJSON(swagger, logger))
	mainMux.HandleFunc("GET /docs", web.SwaggerUI(logger))
	mainMux.Handle("/", api.HandlerFromMux(strictHandler, http.NewServeMux()))

	var wg sync.WaitGroup
	defer wg.Wait()

	wCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wg.Go(func() {
		defer close(out)

		if err := engine.Run(wCtx); err != nil && !errors.Is(err, context.Canceled) {
			errCh <- fmt.Errorf("timewheel engine: %w", err)
		}

		logger.DebugContext(ctx, "Stopped timewheel engine")
	})

	wg.Go(func() {
		for p := range out {
			if err := agentSvc.OnExpire(p); err != nil {
				logger.ErrorContext(ctx, "service failed", logging.Error(err))
			}
		}

		logger.DebugContext(ctx, "Stopped expiry event loop")
	})

	server := http.Server{
		Addr:         cfg.HttpServer.Address,
		Handler:      requestLogger(mainMux),
		ReadTimeout:  cfg.HttpServer.ReadTimeout,
		WriteTimeout: cfg.HttpServer.WriteTimeout,
		IdleTimeout:  cfg.HttpServer.IdleTimeout,
	}
	defer func() {
		logger.DebugContext(ctx, "Stopping Microsonde server")

		sCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.HttpServer.ShutdownTimeout)
		defer cancel()

		healthSvc.Toggle(false)

		if sErr := server.Shutdown(sCtx); sErr != nil {
			err = errors.Join(err, fmt.Errorf("server shutdown: %w", sErr))
		}

		logger.InfoContext(ctx, "Stopped Microsonde server")
	}()

	go func() {
		healthSvc.Toggle(true)

		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
		}

		logger.DebugContext(ctx, "Stopped HTTP server")
	}()

	logger.InfoContext(ctx, "Started Microsonde server", "address", cfg.HttpServer.Address)

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return nil
	}
}

func initDB(cfg config.DBClient) (*sql.DB, error) {
	conn, err := sql.Open(string(cfg.Driver), cfg.Dsn)
	if err != nil {
		return nil, err
	}

	conn.SetMaxOpenConns(cfg.MaxOpenConns)
	conn.SetMaxIdleConns(cfg.MaxIdleConns)
	conn.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	return conn, nil
}
