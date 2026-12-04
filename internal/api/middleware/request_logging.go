package middleware

import (
	"log/slog"
	"net/http"
	"time"
)

func RequestLogger(logger *slog.Logger) func(next http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
			startTime := time.Now()

			next.ServeHTTP(writer, req)

			elapsedTime := time.Since(startTime).Milliseconds()
			logger.Info("Request", "method", req.Method, "path", req.URL.Path, "elapsed", elapsedTime)
		})
	}
}
