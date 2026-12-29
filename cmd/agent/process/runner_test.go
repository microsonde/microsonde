package process_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/microsonde/microsonde/cmd/agent/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeReporter struct {
	mu          sync.Mutex
	events      []process.Event
	ctxs        []context.Context
	startErr    error
	finishedErr error
}

func (f *fakeReporter) ReportEvent(ctx context.Context, ev process.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.events = append(f.events, ev)
	f.ctxs = append(f.ctxs, ctx)

	if ev.Status == process.StatusStarted {
		return f.startErr
	}

	return f.finishedErr
}

func TestRunner_Run(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.DiscardHandler)
	baseCfg := func() process.Config {
		return process.Config{
			AgentID:        uuid.New(),
			ReportTimeout:  2 * time.Second,
			WaitDelay:      2 * time.Second,
			OutputTail:     process.OutputTailOnFailure,
			MaxOutputBytes: 4096,
		}
	}

	t.Run("does not run when context is already canceled", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		rep := &fakeReporter{}
		err := process.NewRunner(rep, baseCfg(), logger).Run(ctx, "sh", "-c", "exit 0")

		assert.ErrorIs(t, err, context.Canceled)
		assert.Empty(t, rep.events)
	})

	t.Run("reports started and finished on success without output tail", func(t *testing.T) {
		t.Parallel()

		rep := &fakeReporter{}
		err := process.NewRunner(rep, baseCfg(), logger).Run(t.Context(), "sh", "-c", "echo ok")
		require.NoError(t, err)

		require.Len(t, rep.events, 2)
		assert.Equal(t, process.StatusStarted, rep.events[0].Status)
		assert.Equal(t, process.StatusFinished, rep.events[1].Status)
		assert.Equal(t, rep.events[0].RunID, rep.events[1].RunID)
		require.NotNil(t, rep.events[1].ExitCode)
		assert.Equal(t, int32(0), *rep.events[1].ExitCode)
		require.NotNil(t, rep.events[1].DurationMS)
		assert.Nil(t, rep.events[1].OutputTail)
	})

	t.Run("sends output tail on success when mode is always", func(t *testing.T) {
		t.Parallel()

		cfg := baseCfg()
		cfg.OutputTail = process.OutputTailAlways

		rep := &fakeReporter{}
		err := process.NewRunner(rep, cfg, logger).Run(t.Context(), "sh", "-c", "echo hello-always")
		require.NoError(t, err)

		require.Len(t, rep.events, 2)
		require.NotNil(t, rep.events[1].OutputTail)
		assert.Contains(t, *rep.events[1].OutputTail, "hello-always")
	})

	t.Run("omits output tail on failure when mode is never", func(t *testing.T) {
		t.Parallel()

		cfg := baseCfg()
		cfg.OutputTail = process.OutputTailNever

		rep := &fakeReporter{}
		err := process.NewRunner(rep, cfg, logger).Run(t.Context(), "sh", "-c", "echo nope >&2; exit 3")

		var exitErr *process.ExitError
		require.ErrorAs(t, err, &exitErr)
		assert.Equal(t, 3, exitErr.Code)

		require.Len(t, rep.events, 2)
		assert.Nil(t, rep.events[1].OutputTail)
	})

	t.Run("reports exit code and stderr tail on failure", func(t *testing.T) {
		t.Parallel()

		rep := &fakeReporter{}
		err := process.NewRunner(rep, baseCfg(), logger).Run(t.Context(), "sh", "-c", "echo boom >&2; exit 42")

		var exitErr *process.ExitError
		require.ErrorAs(t, err, &exitErr)
		assert.Equal(t, 42, exitErr.Code)

		require.Len(t, rep.events, 2)
		require.NotNil(t, rep.events[1].ExitCode)
		assert.Equal(t, int32(42), *rep.events[1].ExitCode)
		require.NotNil(t, rep.events[1].OutputTail)
		assert.Contains(t, *rep.events[1].OutputTail, "boom")
	})

	t.Run("reports 127 when command does not exist", func(t *testing.T) {
		t.Parallel()

		rep := &fakeReporter{}
		err := process.NewRunner(rep, baseCfg(), logger).Run(t.Context(), "definitely-does-not-exist-microsonde")

		var exitErr *process.ExitError
		require.ErrorAs(t, err, &exitErr)
		assert.Equal(t, 127, exitErr.Code)

		require.Len(t, rep.events, 2)
		require.NotNil(t, rep.events[1].ExitCode)
		assert.Equal(t, int32(127), *rep.events[1].ExitCode)
		require.NotNil(t, rep.events[1].OutputTail)
	})

	t.Run("still runs and preserves exit code when reporter fails", func(t *testing.T) {
		t.Parallel()

		rep := &fakeReporter{
			startErr:    errors.New("api down"),
			finishedErr: errors.New("api still down"),
		}
		err := process.NewRunner(rep, baseCfg(), logger).Run(t.Context(), "sh", "-c", "exit 7")

		var exitErr *process.ExitError
		require.ErrorAs(t, err, &exitErr)
		assert.Equal(t, 7, exitErr.Code)
		assert.Len(t, rep.events, 2)
	})

	t.Run("forwards SIGTERM and reports finished with live context", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		go func() {
			time.Sleep(100 * time.Millisecond)
			cancel()
		}()

		rep := &fakeReporter{}
		err := process.NewRunner(rep, baseCfg(), logger).Run(
			ctx, "sh", "-c", "trap 'exit 143' TERM; sleep 10",
		)

		var exitErr *process.ExitError
		require.ErrorAs(t, err, &exitErr)
		assert.Equal(t, 143, exitErr.Code)

		require.Len(t, rep.events, 2)
		assert.Equal(t, process.StatusFinished, rep.events[1].Status)
		assert.NoError(t, rep.ctxs[1].Err())
	})

	t.Run("enforces command timeout", func(t *testing.T) {
		t.Parallel()

		cfg := baseCfg()
		cfg.CommandTimeout = 100 * time.Millisecond

		rep := &fakeReporter{}
		err := process.NewRunner(rep, cfg, logger).Run(
			t.Context(), "sh", "-c", "trap 'exit 143' TERM; sleep 10",
		)

		var exitErr *process.ExitError
		require.ErrorAs(t, err, &exitErr)
		assert.Equal(t, 143, exitErr.Code)

		require.Len(t, rep.events, 2)
		assert.Equal(t, process.StatusFinished, rep.events[1].Status)
	})
}
