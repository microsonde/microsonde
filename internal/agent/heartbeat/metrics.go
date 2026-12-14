package heartbeat

import (
	"context"
	"fmt"
	"time"

	"github.com/microsonde/microsonde/internal/api"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/mem"
)

type (
	MetricsCollectorFunc func(ctx context.Context) (*api.SystemMetrics, error)
)

const (
	cpuSampleWindow = 250 * time.Millisecond
)

func CollectGopsutilMetrics(ctx context.Context) (*api.SystemMetrics, error) {
	vMem, err := mem.VirtualMemoryWithContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("virtual memory: %w", err)
	}

	percentages, err := cpu.PercentWithContext(ctx, cpuSampleWindow, false)
	if err != nil {
		return nil, fmt.Errorf("cpu percent: %w", err)
	}

	var cpuPct float64
	if len(percentages) > 0 {
		cpuPct = percentages[0]
	}

	return &api.SystemMetrics{
		CpuPercent:    cpuPct,
		MemTotalBytes: int64(vMem.Total),
		MemUsedBytes:  int64(vMem.Used),
	}, nil
}

func NoopMetrics(_ context.Context) (*api.SystemMetrics, error) {
	return nil, nil
}
