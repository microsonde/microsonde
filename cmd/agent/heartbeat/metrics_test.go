package heartbeat_test

import (
	"context"
	"testing"

	"github.com/microsonde/microsonde/cmd/agent/heartbeat"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNoopMetrics(t *testing.T) {
	t.Parallel()

	metrics, err := heartbeat.NoopMetrics(context.Background())
	require.NoError(t, err)
	assert.Nil(t, metrics)
}

func TestCollectGopsutilMetrics(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()

		metrics, err := heartbeat.CollectGopsutilMetrics(context.Background())
		require.NoError(t, err)
		require.NotNil(t, metrics)

		assert.Positive(t, metrics.MemTotalBytes)
		assert.GreaterOrEqual(t, metrics.MemUsedBytes, int64(0))
		assert.LessOrEqual(t, metrics.MemUsedBytes, metrics.MemTotalBytes)
		assert.GreaterOrEqual(t, metrics.CpuPercent, 0.0)
		assert.LessOrEqual(t, metrics.CpuPercent, 100.0)
	})
}

func TestMetricsCollectorFuncCompatibility(t *testing.T) {
	t.Parallel()

	collectors := []struct {
		name string
		fn   heartbeat.MetricsCollectorFunc
	}{
		{name: "CollectGopsutilMetrics", fn: heartbeat.CollectGopsutilMetrics},
		{name: "NoopMetrics", fn: heartbeat.NoopMetrics},
	}

	for _, tc := range collectors {
		assert.NotNil(t, tc.fn, "collector %s should not be nil", tc.name)
	}
}
