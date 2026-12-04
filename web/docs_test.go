package web_test

import (
	"bytes"
	"encoding/json/v2"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/microsonde/microsonde/web"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSwaggerJSON(t *testing.T) {
	spec := &openapi3.T{
		OpenAPI: "3.0.0",
		Info: &openapi3.Info{
			Title:   "Test API",
			Version: "1.0.0",
		},
	}

	t.Run("success", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))

		req := httptest.NewRequest(http.MethodGet, "/swagger.json", nil)
		rec := httptest.NewRecorder()

		handler := web.SwaggerJSON(spec, logger)
		handler(rec, req)

		res := rec.Result()
		t.Cleanup(func() {
			assert.NoError(t, res.Body.Close())
		})

		require.Equal(t, http.StatusOK, res.StatusCode)
		assert.Equal(t, "application/json", res.Header.Get("Content-Type"))

		var got openapi3.T
		require.NoError(t, json.UnmarshalRead(res.Body, &got))
		require.NotNil(t, got.Info)
		assert.Equal(t, "Test API", got.Info.Title)
		assert.Equal(t, "1.0.0", got.Info.Version)
		assert.Empty(t, logBuf.String())
	})

	t.Run("write error logs error", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))

		req := httptest.NewRequest(http.MethodGet, "/swagger.json", nil)
		rec := httptest.NewRecorder()
		rec.WriteHeader(http.StatusNoContent)

		handler := web.SwaggerJSON(spec, logger)
		handler(rec, req)

		assert.Contains(t, logBuf.String(), "Error encoding swagger spec")
		assert.Contains(t, logBuf.String(), http.ErrBodyNotAllowed.Error())
	})
}

func TestSwaggerUI(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))

		req := httptest.NewRequest(http.MethodGet, "/docs", nil)
		rec := httptest.NewRecorder()

		handler := web.SwaggerUI(logger)
		handler(rec, req)

		res := rec.Result()
		t.Cleanup(func() {
			assert.NoError(t, res.Body.Close())
		})

		require.Equal(t, http.StatusOK, res.StatusCode)
		assert.Equal(t, "text/html", res.Header.Get("Content-Type"))

		body := rec.Body.String()
		assert.Contains(t, body, `<div id="swagger-ui"></div>`)
		assert.Contains(t, body, `url: '/swagger.json'`)
		assert.Empty(t, logBuf.String())
	})

	t.Run("write error logs error", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))

		req := httptest.NewRequest(http.MethodGet, "/docs", nil)
		rec := httptest.NewRecorder()
		rec.WriteHeader(http.StatusNoContent)

		handler := web.SwaggerUI(logger)
		handler(rec, req)

		assert.Contains(t, logBuf.String(), "Error encoding swagger spec")
		assert.Contains(t, logBuf.String(), http.ErrBodyNotAllowed.Error())
	})
}
