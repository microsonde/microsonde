package logging

import (
	"log/slog"
	"os"

	"github.com/microsonde/microsonde/internal/config"
)

const (
	keyComponent = "component"
	keyError     = "error"
)

func New(component string, cfg config.Logging) *slog.Logger {
	return slog.New(
		slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level: cfg.Level,
		}).WithAttrs([]slog.Attr{
			slog.String(keyComponent, component),
		}),
	)
}

func Error(err error) slog.Attr {
	return slog.String(keyError, err.Error())
}
