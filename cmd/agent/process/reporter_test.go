package process_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"uuid"

	"github.com/microsonde/microsonde/cmd/agent/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHTTPReporter_ReportEvent(t *testing.T) {
	t.Parallel()

	agentID := uuid.New()
	runID := uuid.New()

	t.Run("posts JSON payload with bearer token", func(t *testing.T) {
		t.Parallel()

		var gotMethod, gotPath, gotAuth, gotContentType string
		var gotEvent process.Event

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotMethod = r.Method
			gotPath = r.URL.Path
			gotAuth = r.Header.Get("Authorization")
			gotContentType = r.Header.Get("Content-Type")

			if err := json.NewDecoder(r.Body).Decode(&gotEvent); err != nil {
				t.Errorf("decode body: %v", err)
			}

			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		exitCode := int32(2)
		durationMS := int64(150)
		tail := "boom"
		ev := process.Event{
			AgentID:    agentID,
			RunID:      runID,
			Status:     process.StatusFinished,
			ExitCode:   &exitCode,
			DurationMS: &durationMS,
			OutputTail: &tail,
		}

		rep := process.NewHTTPReporter(srv.Client(), srv.URL+"///", "secret-token")
		require.NoError(t, rep.ReportEvent(t.Context(), ev))

		assert.Equal(t, http.MethodPost, gotMethod)
		assert.Equal(t, "/v1/agent/jobs/"+agentID.String()+"/events", gotPath)
		assert.Equal(t, "Bearer secret-token", gotAuth)
		assert.Equal(t, "application/json", gotContentType)
		assert.Equal(t, ev, gotEvent)
	})

	t.Run("returns error with body on non-2xx status", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("invalid token"))
		}))
		defer srv.Close()

		rep := process.NewHTTPReporter(srv.Client(), srv.URL, "bad")
		err := rep.ReportEvent(t.Context(), process.Event{AgentID: agentID, RunID: runID, Status: process.StatusStarted})

		require.ErrorContains(t, err, "401")
		require.ErrorContains(t, err, "invalid token")
	})

	t.Run("returns error when context is canceled", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		rep := process.NewHTTPReporter(http.DefaultClient, "http://127.0.0.1:1", "tok")
		err := rep.ReportEvent(ctx, process.Event{AgentID: agentID, RunID: runID, Status: process.StatusStarted})

		assert.ErrorIs(t, err, context.Canceled)
	})
}
