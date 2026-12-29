package process_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/microsonde/microsonde/cmd/agent/process"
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
				name:    "missing command",
				args:    []string{"--agent-id", agentID.String(), "--token", "tok", "--endpoint", "http://example.com"},
				wantErr: "missing command to execute",
			},
			{
				name:    "unsupported endpoint scheme",
				args:    []string{"--agent-id", agentID.String(), "--token", "tok", "--endpoint", "ftp://example.com", "--", "true"},
				wantErr: "invalid endpoint URL",
			},
			{
				name:    "endpoint without host",
				args:    []string{"--agent-id", agentID.String(), "--token", "tok", "--endpoint", "http://", "--", "true"},
				wantErr: "invalid endpoint URL",
			},
			{
				name:    "blank token",
				args:    []string{"--agent-id", agentID.String(), "--token", "   ", "--endpoint", "http://example.com", "--", "true"},
				wantErr: "token must not be empty",
			},
			{
				name:    "invalid agent id",
				args:    []string{"--agent-id", "not-a-uuid", "--token", "tok", "--endpoint", "http://example.com", "--", "true"},
				wantErr: "parse agent id",
			},
			{
				name:    "zero client timeout",
				args:    []string{"--agent-id", agentID.String(), "--token", "tok", "--endpoint", "http://example.com", "--client-timeout", "0s", "--", "true"},
				wantErr: "client timeout must be positive",
			},
			{
				name:    "negative command timeout",
				args:    []string{"--agent-id", agentID.String(), "--token", "tok", "--endpoint", "http://example.com", "--command-timeout", "-1s", "--", "true"},
				wantErr: "command timeout must not be negative",
			},
			{
				name:    "negative wait delay",
				args:    []string{"--agent-id", agentID.String(), "--token", "tok", "--endpoint", "http://example.com", "--wait-delay", "-1s", "--", "true"},
				wantErr: "wait delay must not be negative",
			},
			{
				name:    "invalid output-tail mode",
				args:    []string{"--agent-id", agentID.String(), "--token", "tok", "--endpoint", "http://example.com", "--output-tail", "sometimes", "--", "true"},
				wantErr: "invalid output-tail mode",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				called := false
				builder := func(rep process.EventReporter, cfg process.Config, l *slog.Logger) *process.Runner {
					called = true
					return process.NewRunner(rep, cfg, l)
				}

				err := process.Command(builder).Run(t.Context(), append([]string{"run"}, tc.args...))
				require.ErrorContains(t, err, tc.wantErr)
				assert.False(t, called)
			})
		}
	})

	t.Run("wires defaults and custom flags into runner builder", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		var (
			gotCfg    process.Config
			gotLogger *slog.Logger
		)

		builder := func(rep process.EventReporter, cfg process.Config, l *slog.Logger) *process.Runner {
			gotCfg = cfg
			gotLogger = l
			return process.NewRunner(rep, cfg, l)
		}

		err := process.Command(builder).Run(ctx, []string{
			"run",
			"--agent-id", agentID.String(),
			"--token", "tok",
			"--endpoint", "http://example.com",
			"--client-timeout", "5s",
			"--command-timeout", "30s",
			"--wait-delay", "3s",
			"--output-tail", "always",
			"--debug",
			"--", "echo", "hi",
		})
		assert.ErrorIs(t, err, context.Canceled)

		assert.Equal(t, agentID, gotCfg.AgentID)
		assert.Equal(t, 5*time.Second, gotCfg.ReportTimeout)
		assert.Equal(t, 30*time.Second, gotCfg.CommandTimeout)
		assert.Equal(t, 3*time.Second, gotCfg.WaitDelay)
		assert.Equal(t, process.OutputTailAlways, gotCfg.OutputTail)
		assert.Equal(t, process.DefaultMaxOutputBytes, gotCfg.MaxOutputBytes)
		require.NotNil(t, gotLogger)
		assert.True(t, gotLogger.Enabled(t.Context(), slog.LevelDebug))
	})

	t.Run("runs command end to end and reports events over HTTP", func(t *testing.T) {
		t.Parallel()

		var (
			mu     sync.Mutex
			events []process.Event
			auth   string
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var ev process.Event
			if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
				t.Errorf("decode body: %v", err)
			}

			mu.Lock()
			auth = r.Header.Get("Authorization")
			events = append(events, ev)
			mu.Unlock()

			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		err := process.Command(process.NewRunner).Run(t.Context(), []string{
			"run",
			"--agent-id", agentID.String(),
			"--token", "secret-token",
			"--endpoint", srv.URL,
			"--", "sh", "-c", "exit 0",
		})
		require.NoError(t, err)

		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, "Bearer secret-token", auth)
		require.Len(t, events, 2)
		assert.Equal(t, process.StatusStarted, events[0].Status)
		assert.Equal(t, process.StatusFinished, events[1].Status)
		assert.Equal(t, events[0].RunID, events[1].RunID)
		require.NotNil(t, events[1].ExitCode)
		assert.Equal(t, int32(0), *events[1].ExitCode)
	})
}
