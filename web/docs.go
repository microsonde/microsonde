package web

import (
	"encoding/json/v2"
	"log/slog"
	"net/http"

	_ "embed"

	"github.com/getkin/kin-openapi/openapi3"
)

//go:embed swagger-ui.html
var swaggerUI []byte

func SwaggerJSON(swagger *openapi3.T, logger *slog.Logger) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		if err := json.MarshalWrite(w, swagger); err != nil {
			logger.Error("Error encoding swagger spec", "error", err)
		}
	}
}

func SwaggerUI(logger *slog.Logger) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")

		if _, err := w.Write(swaggerUI); err != nil {
			logger.Error("Error encoding swagger spec", "error", err)
		}
	}
}
