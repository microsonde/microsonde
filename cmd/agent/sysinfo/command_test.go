package sysinfo_test

import (
	"bytes"
	"encoding/json"
	"os"
	"runtime"
	"testing"

	"github.com/microsonde/microsonde/cmd/agent/sysinfo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommand(t *testing.T) {
	t.Parallel()

	t.Run("default text output includes host info and metrics", func(t *testing.T) {
		t.Parallel()

		expectedHostname, err := os.Hostname()
		require.NoError(t, err)

		var buf bytes.Buffer
		cmd := sysinfo.Command()
		cmd.Writer = &buf

		require.NoError(t, cmd.Run(t.Context(), []string{"sysinfo"}))

		out := buf.String()
		assert.Contains(t, out, "OS:        "+runtime.GOOS)
		assert.Contains(t, out, "Arch:      "+runtime.GOARCH)
		assert.Contains(t, out, "Hostname:  "+expectedHostname)
		assert.Contains(t, out, "CPU:")
		assert.Contains(t, out, "Memory:")
		assert.Regexp(t, `Memory:\s+\d+(\.\d{2})? [KMGTPE]?i?B / \d+(\.\d{2})? [KMGTPE]?i?B`, out)
	})

	t.Run("text output without hostname and metrics", func(t *testing.T) {
		t.Parallel()

		var buf bytes.Buffer
		cmd := sysinfo.Command()
		cmd.Writer = &buf

		require.NoError(t, cmd.Run(t.Context(), []string{"sysinfo", "--hostname=false", "--metrics=false"}))

		out := buf.String()
		assert.Contains(t, out, "OS:    "+runtime.GOOS)
		assert.Contains(t, out, "Arch:  "+runtime.GOARCH)
		assert.NotContains(t, out, "Hostname:")
		assert.NotContains(t, out, "CPU:")
		assert.NotContains(t, out, "Memory:")
	})

	t.Run("json output includes host info and metrics", func(t *testing.T) {
		t.Parallel()

		expectedHostname, err := os.Hostname()
		require.NoError(t, err)

		var buf bytes.Buffer
		cmd := sysinfo.Command()
		cmd.Writer = &buf

		require.NoError(t, cmd.Run(t.Context(), []string{"sysinfo", "--json"}))

		var got struct {
			Host    *sysinfo.HostInfo `json:"host"`
			Metrics *sysinfo.Metrics  `json:"metrics"`
		}
		require.NoError(t, json.Unmarshal(buf.Bytes(), &got))

		require.NotNil(t, got.Host)
		assert.Equal(t, runtime.GOOS, got.Host.OS)
		assert.Equal(t, runtime.GOARCH, got.Host.Arch)
		assert.Equal(t, expectedHostname, got.Host.Hostname)

		require.NotNil(t, got.Metrics)
		assert.Positive(t, got.Metrics.MemTotalBytes)
		assert.GreaterOrEqual(t, got.Metrics.MemUsedBytes, int64(0))
		assert.LessOrEqual(t, got.Metrics.MemUsedBytes, got.Metrics.MemTotalBytes)
		assert.GreaterOrEqual(t, got.Metrics.CPUPercent, 0.0)
		assert.LessOrEqual(t, got.Metrics.CPUPercent, 100.0)
	})

	t.Run("json output omits metrics when disabled", func(t *testing.T) {
		t.Parallel()

		var buf bytes.Buffer
		cmd := sysinfo.Command()
		cmd.Writer = &buf

		require.NoError(t, cmd.Run(t.Context(), []string{"sysinfo", "-j", "--hostname=false", "--metrics=false"}))

		var got map[string]any
		require.NoError(t, json.Unmarshal(buf.Bytes(), &got))

		assert.Contains(t, got, "host")
		assert.NotContains(t, got, "metrics")
	})
}
