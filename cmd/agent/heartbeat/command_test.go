package heartbeat_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"runtime"
	"testing"
	"time"
	"uuid"

	"github.com/microsonde/microsonde/cmd/agent/heartbeat"
	"github.com/microsonde/microsonde/internal/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommand(t *testing.T) {
	t.Parallel()

	agentID := uuid.New()

	t.Run("validation errors", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name    string
			args    []string
			wantErr string
		}{
			{
				name:    "unsupported endpoint scheme",
				args:    []string{"--endpoint", "ftp://example.com"},
				wantErr: "invalid endpoint URL",
			},
			{
				name:    "endpoint without scheme",
				args:    []string{"--endpoint", "localhost:9119"},
				wantErr: "invalid endpoint URL",
			},
			{
				name:    "endpoint without host",
				args:    []string{"--endpoint", "http://"},
				wantErr: "invalid endpoint URL",
			},
			{
				name:    "malformed endpoint URL",
				args:    []string{"--endpoint", "http://[::1"},
				wantErr: "invalid endpoint URL",
			},
			{
				name:    "zero interval",
				args:    []string{"--interval", "0s"},
				wantErr: "interval must be positive",
			},
			{
				name:    "negative interval",
				args:    []string{"--interval", "-5s"},
				wantErr: "interval must be positive",
			},
			{
				name:    "zero grace period",
				args:    []string{"--grace-period", "0s"},
				wantErr: "grace period must be positive",
			},
			{
				name:    "negative grace period",
				args:    []string{"--grace-period", "-1s"},
				wantErr: "grace period must be positive",
			},
			{
				name:    "zero client timeout",
				args:    []string{"--client-timeout", "0s"},
				wantErr: "client timeout must be positive",
			},
			{
				name:    "negative client timeout",
				args:    []string{"--client-timeout", "-1s"},
				wantErr: "client timeout must be positive",
			},
			{
				name:    "invalid agent id",
				args:    []string{"--agent-id", "not-a-uuid"},
				wantErr: "parse agent id",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				called := false
				builder := func(c api.ClientWithResponsesInterface, cfg heartbeat.Config, l *slog.Logger, m heartbeat.MetricsCollectorFunc) *heartbeat.Processor {
					called = true
					return nil
				}

				baseArgs := []string{
					"microsonde", "heartbeat",
					"--agent-id", agentID.String(),
					"--token", "test-token",
					"--endpoint", "http://example.com",
				}

				require.ErrorContains(
					t,
					heartbeat.Command(builder).Run(t.Context(), append(baseArgs, tc.args...)),
					tc.wantErr,
				)
				assert.False(t, called)
			})
		}
	})

	t.Run("wires defaults into processor builder", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		var (
			gotClient    api.ClientWithResponsesInterface
			gotCfg       heartbeat.Config
			gotLogger    *slog.Logger
			gotCollector heartbeat.MetricsCollectorFunc
		)

		builder := func(c api.ClientWithResponsesInterface, cfg heartbeat.Config, l *slog.Logger, m heartbeat.MetricsCollectorFunc) *heartbeat.Processor {
			gotClient = c
			gotCfg = cfg
			gotLogger = l
			gotCollector = m

			return heartbeat.NewProcessor(c, cfg, l, m)
		}

		assert.ErrorIs(
			t,
			heartbeat.Command(builder).
				Run(ctx, []string{
					"microsonde", "heartbeat",
					"--agent-id", agentID.String(),
					"--token", "test-token",
					"--endpoint", "http://example.com///",
					"--client-timeout", "5s",
				}),
			context.Canceled,
		)

		expectedHost, err := os.Hostname()
		require.NoError(t, err)

		assert.Equal(t, agentID, gotCfg.AgentID)
		assert.Equal(t, "0.0.1", gotCfg.AgentVersion)
		require.NotNil(t, gotCfg.Hostname)
		assert.Equal(t, expectedHost, *gotCfg.Hostname)
		require.NotNil(t, gotCfg.Os)
		assert.Equal(t, runtime.GOOS, *gotCfg.Os)
		require.NotNil(t, gotCfg.Arch)
		assert.Equal(t, runtime.GOARCH, *gotCfg.Arch)

		assert.Equal(t,
			reflect.ValueOf(heartbeat.CollectGopsutilMetrics).Pointer(),
			reflect.ValueOf(gotCollector).Pointer(),
		)

		require.NotNil(t, gotLogger)
		assert.True(t, gotLogger.Enabled(t.Context(), slog.LevelInfo))
		assert.False(t, gotLogger.Enabled(t.Context(), slog.LevelDebug))

		apiClient, ok := gotClient.(*api.ClientWithResponses)
		require.True(t, ok)
		inner, ok := apiClient.ClientInterface.(*api.Client)
		require.True(t, ok)
		assert.Equal(t, "http://example.com/", inner.Server)

		httpClient, ok := inner.Client.(*http.Client)
		require.True(t, ok)
		assert.Equal(t, 5*time.Second, httpClient.Timeout)
	})

	t.Run("respects disabled metrics, disabled host info, and debug flag", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		var (
			gotCfg       heartbeat.Config
			gotLogger    *slog.Logger
			gotCollector heartbeat.MetricsCollectorFunc
		)

		builder := func(c api.ClientWithResponsesInterface, cfg heartbeat.Config, l *slog.Logger, m heartbeat.MetricsCollectorFunc) *heartbeat.Processor {
			gotCfg = cfg
			gotLogger = l
			gotCollector = m

			return heartbeat.NewProcessor(c, cfg, l, m)
		}

		assert.ErrorIs(
			t,
			heartbeat.Command(builder).
				Run(ctx, []string{
					"microsonde", "heartbeat",
					"--agent-id", agentID.String(),
					"--token", "test-token",
					"--endpoint", "https://example.com",
					"--metrics=false",
					"--host-info=false",
					"--debug=true",
				}),
			context.Canceled,
		)

		assert.Nil(t, gotCfg.Hostname)
		assert.Nil(t, gotCfg.Os)
		assert.Nil(t, gotCfg.Arch)

		assert.Equal(t,
			reflect.ValueOf(heartbeat.NoopMetrics).Pointer(),
			reflect.ValueOf(gotCollector).Pointer(),
		)

		require.NotNil(t, gotLogger)
		assert.True(t, gotLogger.Enabled(t.Context(), slog.LevelDebug))
	})

	t.Run("sends bearer token to trimmed endpoint", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var gotMethod, gotPath, gotAuth string

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotMethod = r.Method
			gotPath = r.URL.Path
			gotAuth = r.Header.Get("Authorization")
			cancel()

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			if _, err := w.Write([]byte(`{"backoff":0}`)); err != nil {
				t.Fatalf("failed to send response: %v", err)
			}
		}))
		defer srv.Close()

		assert.ErrorIs(
			t,
			heartbeat.Command(heartbeat.NewProcessor).
				Run(ctx, []string{
					"microsonde", "heartbeat",
					"--agent-id", agentID.String(),
					"--token", "secret-token",
					"--endpoint", srv.URL + "///",
					"--interval", "20ms",
					"--grace-period", "60ms",
					"--metrics=false",
				}),
			context.Canceled,
		)

		assert.Equal(t, http.MethodPost, gotMethod)
		assert.Equal(t, "/v1/agent/heartbeat", gotPath)
		assert.Equal(t, "Bearer secret-token", gotAuth)
	})
}
