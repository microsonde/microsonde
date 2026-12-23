package sysinfo

import (
	"context"
	"fmt"
	"os"
	"runtime"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/mem"
)

type (
	HostInfo struct {
		OS       string `json:"os"`
		Arch     string `json:"arch"`
		Hostname string `json:"hostname"`
	}

	Metrics struct {
		CPUPercent    float64 `json:"cpu_percent"`
		MemTotalBytes int64   `json:"mem_total_bytes"`
		MemUsedBytes  int64   `json:"mem_used_bytes"`
	}

	InfoOption func(*infoOptions)

	MetricsOption func(*metricsOptions)

	MetricsCollector func(ctx context.Context) (*Metrics, error)

	infoOptions struct {
		includeHostname bool
	}

	metricsOptions struct {
		collector MetricsCollector
	}
)

func WithHostname(enabled bool) InfoOption {
	return func(o *infoOptions) {
		o.includeHostname = enabled
	}
}

func WithCollector(collector MetricsCollector) MetricsOption {
	return func(o *metricsOptions) {
		o.collector = collector
	}
}

func Info(opts ...InfoOption) (*HostInfo, error) {
	cfg := infoOptions{}

	for _, opt := range opts {
		if opt == nil {
			continue
		}

		opt(&cfg)
	}

	h, err := hostname(cfg)
	if err != nil {
		return nil, fmt.Errorf("get hostname: %w", err)
	}

	return &HostInfo{
		OS:       runtime.GOOS,
		Arch:     runtime.GOARCH,
		Hostname: h,
	}, nil
}

func Collect(ctx context.Context, opts ...MetricsOption) (*Metrics, error) {
	cfg := metricsOptions{}

	for _, opt := range opts {
		if opt == nil {
			continue
		}

		opt(&cfg)
	}

	collector := NoopMetrics
	if cfg.collector != nil {
		collector = cfg.collector
	}

	return collector(ctx)
}

func GopsutilMetrics(ctx context.Context) (*Metrics, error) {
	vMem, err := mem.VirtualMemoryWithContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("virtual memory: %w", err)
	}

	percentages, err := cpu.PercentWithContext(ctx, 0, false)
	if err != nil {
		return nil, fmt.Errorf("cpu percent: %w", err)
	}

	var cpuPct float64
	if len(percentages) > 0 {
		cpuPct = percentages[0]
	}

	return &Metrics{
		CPUPercent:    cpuPct,
		MemTotalBytes: int64(vMem.Total),
		MemUsedBytes:  int64(vMem.Used),
	}, nil
}

func NoopMetrics(_ context.Context) (*Metrics, error) {
	return nil, nil
}

func hostname(cfg infoOptions) (string, error) {
	if !cfg.includeHostname {
		return "", nil
	}

	return os.Hostname()
}
