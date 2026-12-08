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
	"syscall"

	"github.com/microsonde/microsonde/internal/api"
	"github.com/microsonde/microsonde/internal/api/middleware"
	"github.com/microsonde/microsonde/internal/config"
	"github.com/microsonde/microsonde/internal/logging"
	"github.com/microsonde/microsonde/internal/service"
	"github.com/microsonde/microsonde/web"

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
	dbConn, err := initDB(cfg.DB)
	if err != nil {
		return fmt.Errorf("init db: %w", err)
	}
	defer func() {
		if cErr := dbConn.Close(); cErr != nil {
			err = errors.Join(err, fmt.Errorf("close db: %w", cErr))
		}
	}()

	swagger, err := api.GetSpec()
	if err != nil {
		return fmt.Errorf("loading swagger spec: %w", err)
	}

	healthSvc := service.NewHealth(dbConn)
	agentSvc := service.NewAgentService()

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

		logger.InfoContext(ctx, "Stopping Otto server")

		healthSvc.Toggle(false)

		if err := server.Shutdown(ctx); err != nil {
			logger.Error("HTTP shutdown error", "error", err)
		}

		logger.InfoContext(ctx, "Stopped Otto server")
	}()

	go func() {
		healthSvc.Toggle(true)

		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server error", "error", err)
		}
	}()

	logger.Info("Started Otto server", "address", cfg.Http.Address)

	<-ctx.Done()

	return nil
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
