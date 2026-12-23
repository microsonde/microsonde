package sysinfo_test

import (
	"context"
	"errors"
	"os"
	"runtime"
	"testing"

	"github.com/microsonde/microsonde/cmd/agent/sysinfo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInfo(t *testing.T) {
	t.Parallel()

	t.Run("default without hostname", func(t *testing.T) {
		t.Parallel()

		info, err := sysinfo.Info()
		require.NoError(t, err)
		require.NotNil(t, info)

		assert.Equal(t, runtime.GOOS, info.OS)
		assert.Equal(t, runtime.GOARCH, info.Arch)
		assert.Empty(t, info.Hostname)
	})

	t.Run("with hostname disabled", func(t *testing.T) {
		t.Parallel()

		info, err := sysinfo.Info(sysinfo.WithHostname(false))
		require.NoError(t, err)
		require.NotNil(t, info)

		assert.Equal(t, runtime.GOOS, info.OS)
		assert.Equal(t, runtime.GOARCH, info.Arch)
		assert.Empty(t, info.Hostname)
	})

	t.Run("with hostname enabled", func(t *testing.T) {
		t.Parallel()

		expectedHostname, err := os.Hostname()
		require.NoError(t, err)

		info, err := sysinfo.Info(sysinfo.WithHostname(true))
		require.NoError(t, err)
		require.NotNil(t, info)

		assert.Equal(t, runtime.GOOS, info.OS)
		assert.Equal(t, runtime.GOARCH, info.Arch)
		assert.Equal(t, expectedHostname, info.Hostname)
	})

	t.Run("ignores nil option", func(t *testing.T) {
		t.Parallel()

		info, err := sysinfo.Info(nil)
		require.NoError(t, err)
		require.NotNil(t, info)

		assert.Equal(t, runtime.GOOS, info.OS)
		assert.Equal(t, runtime.GOARCH, info.Arch)
		assert.Empty(t, info.Hostname)
	})
}

func TestCollect(t *testing.T) {
	t.Parallel()

	t.Run("default uses noop collector", func(t *testing.T) {
		t.Parallel()

		metrics, err := sysinfo.Collect(t.Context())
		require.NoError(t, err)
		assert.Nil(t, metrics)
	})

	t.Run("nil collector falls back to noop", func(t *testing.T) {
		t.Parallel()

		metrics, err := sysinfo.Collect(t.Context(), sysinfo.WithCollector(nil))
		require.NoError(t, err)
		assert.Nil(t, metrics)
	})

	t.Run("ignores nil option", func(t *testing.T) {
		t.Parallel()

		metrics, err := sysinfo.Collect(t.Context(), nil)
		require.NoError(t, err)
		assert.Nil(t, metrics)
	})

	t.Run("custom collector returns metrics and receives context", func(t *testing.T) {
		t.Parallel()

		expected := &sysinfo.Metrics{
			CPUPercent:    42.5,
			MemTotalBytes: 1024,
			MemUsedBytes:  512,
		}

		metrics, err := sysinfo.Collect(t.Context(), sysinfo.WithCollector(func(c context.Context) (*sysinfo.Metrics, error) {
			return expected, nil
		}))

		require.NoError(t, err)
		assert.Equal(t, expected, metrics)
	})

	t.Run("custom collector propagates error", func(t *testing.T) {
		t.Parallel()

		expectedErr := errors.New("collector failed")

		metrics, err := sysinfo.Collect(t.Context(), sysinfo.WithCollector(func(_ context.Context) (*sysinfo.Metrics, error) {
			return nil, expectedErr
		}))

		require.ErrorIs(t, err, expectedErr)
		assert.Nil(t, metrics)
	})
}

func TestNoopMetrics(t *testing.T) {
	t.Parallel()

	metrics, err := sysinfo.NoopMetrics(t.Context())
	require.NoError(t, err)
	assert.Nil(t, metrics)
}

func TestGopsutilMetrics(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()

		metrics, err := sysinfo.GopsutilMetrics(t.Context())
		require.NoError(t, err)
		require.NotNil(t, metrics)

		assert.Positive(t, metrics.MemTotalBytes)
		assert.GreaterOrEqual(t, metrics.MemUsedBytes, int64(0))
		assert.LessOrEqual(t, metrics.MemUsedBytes, metrics.MemTotalBytes)
		assert.GreaterOrEqual(t, metrics.CPUPercent, 0.0)
		assert.LessOrEqual(t, metrics.CPUPercent, 100.0)
	})
}

func TestMetricsCollectorCompatibility(t *testing.T) {
	t.Parallel()

	collectors := []struct {
		name string
		fn   sysinfo.MetricsCollector
	}{
		{name: "GopsutilMetrics", fn: sysinfo.GopsutilMetrics},
		{name: "NoopMetrics", fn: sysinfo.NoopMetrics},
	}

	for _, tc := range collectors {
		assert.NotNil(t, tc.fn, "collector %s should not be nil", tc.name)
	}
}
