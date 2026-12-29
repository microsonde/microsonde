package sysinfo

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	"github.com/urfave/cli/v3"
)

const (
	HostnameFlag = "hostname"
	MetricsFlag  = "metrics"
	JSONFlag     = "json"
)

type output struct {
	Host    *HostInfo `json:"host"`
	Metrics *Metrics  `json:"metrics,omitempty"`
}

func Command() *cli.Command {
	return &cli.Command{
		Name:    "sysinfo",
		Aliases: []string{"info"},
		Usage:   "Print host information and system metrics",
		Action:  execute,
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:    HostnameFlag,
				Usage:   "Include host hostname",
				Sources: cli.EnvVars("MICROSONDE_HOST_INFO"),
				Value:   true,
			},
			&cli.BoolFlag{
				Name:    MetricsFlag,
				Usage:   "Collect and print system metrics",
				Sources: cli.EnvVars("MICROSONDE_METRICS"),
				Value:   true,
			},
			&cli.BoolFlag{
				Name:    JSONFlag,
				Usage:   "Output in JSON format",
				Aliases: []string{"j"},
				Value:   false,
			},
		},
	}
}

func execute(ctx context.Context, cmd *cli.Command) error {
	hostInfo, err := Info(WithHostname(cmd.Bool(HostnameFlag)))
	if err != nil {
		return fmt.Errorf("get host info: %w", err)
	}

	collector := NoopMetrics
	if cmd.Bool(MetricsFlag) {
		collector = GopsutilMetrics
	}

	metrics, err := Collect(ctx, WithCollector(collector))
	if err != nil {
		return fmt.Errorf("collect metrics: %w", err)
	}

	out := output{
		Host:    hostInfo,
		Metrics: metrics,
	}

	if cmd.Bool(JSONFlag) {
		enc := json.NewEncoder(cmd.Writer)
		enc.SetIndent("", "  ")

		return enc.Encode(out)
	}

	return out.writeText(cmd.Writer)
}

func formatBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}

	div, exp := int64(unit), 0
	for n := b / unit; n >= unit && exp < 5; n /= unit {
		div *= unit
		exp++
	}

	return fmt.Sprintf("%.2f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}

func (o output) writeText(w io.Writer) error {
	lines := []string{
		fmt.Sprintf("OS:\t%s", o.Host.OS),
		fmt.Sprintf("Arch:\t%s", o.Host.Arch),
	}

	if o.Host.Hostname != "" {
		lines = append(lines, fmt.Sprintf("Hostname:\t%s", o.Host.Hostname))
	}

	if o.Metrics != nil {
		lines = append(lines,
			fmt.Sprintf("CPU:\t%.2f%%", o.Metrics.CPUPercent),
			fmt.Sprintf("Memory:\t%s / %s", formatBytes(o.Metrics.MemUsedBytes), formatBytes(o.Metrics.MemTotalBytes)),
		)
	}

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, strings.Join(lines, "\n")); err != nil {
		return fmt.Errorf("write output: %w", err)
	}

	return tw.Flush()
}
