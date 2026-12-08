package heartbeat

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/urfave/cli/v3"
)

type (
	Request struct {
		AgentVersion string `json:"agent_version"`
		Hostname     string `json:"hostname,omitzero"`
		OS           string `json:"os,omitzero"`
		Arch         string `json:"arch,omitzero"`
		UptimeSec    int64  `json:"uptime_sec,omitzero"`
	}

	SuccessResponse struct {
		Status          string `json:"status"`
		NextIntervalSec int    `json:"next_interval_sec"`
	}

	ErrorResponse struct {
		Message string `json:"message"`
	}

	Processor struct {
		client       *http.Client
		endpoint     string
		token        string
		agentVersion string
		hostname     string
		logger       *slog.Logger
	}
)

const (
	IntervalFlag      = "interval"
	EndpointFlag      = "endpoint"
	TokenFlag         = "token"
	ClientTimeoutFlag = "client-timeout"

	maxResponseBytes = 1 << 20
)

func Command(logger *slog.Logger) func(ctx context.Context, cmd *cli.Command) error {
	return func(ctx context.Context, cmd *cli.Command) error {
		timer := time.NewTimer(0)
		defer timer.Stop()

		hostname, err := os.Hostname()
		if err != nil {
			return fmt.Errorf("get hostname: %w", err)
		}

		p := Processor{
			client: &http.Client{
				Timeout: cmd.Duration(ClientTimeoutFlag),
			},
			endpoint:     strings.TrimRight(cmd.String(EndpointFlag), "/") + "/v1/agent/heartbeat",
			token:        cmd.String(TokenFlag),
			agentVersion: cmd.Version,
			hostname:     hostname,
			logger:       logger,
		}

		defaultInterval := cmd.Duration(IntervalFlag)

		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				nextDelay := defaultInterval

				resp, err := p.sendHeartbeat(ctx)
				if err != nil {
					p.logger.ErrorContext(ctx, "heartbeat failed", "err", err, "retry_in", nextDelay)
				} else if resp.NextIntervalSec > 0 {
					nextDelay = time.Duration(resp.NextIntervalSec) * time.Second
				}

				timer.Reset(nextDelay)
			}
		}
	}
}

func (p *Processor) sendHeartbeat(ctx context.Context) (_ SuccessResponse, err error) {
	var out SuccessResponse

	payload := Request{
		AgentVersion: p.agentVersion,
		Hostname:     p.hostname,
		OS:           runtime.GOOS,
		Arch:         runtime.GOARCH,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return out, fmt.Errorf("marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(body))
	if err != nil {
		return out, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+p.token)

	resp, err := p.client.Do(req)
	if err != nil {
		return out, fmt.Errorf("execute request: %w", err)
	}
	defer func() {
		if cErr := resp.Body.Close(); cErr != nil {
			err = errors.Join(err, fmt.Errorf("close response body: %w", cErr))
		}
	}()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return out, fmt.Errorf("read response body: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		var apiErr ErrorResponse

		if json.Unmarshal(respBytes, &apiErr) == nil && apiErr.Message != "" {
			return out, fmt.Errorf("unexpected status %s: %s", resp.Status, apiErr.Message)
		}

		return out, fmt.Errorf("unexpected status: %s", resp.Status)
	}

	if err := json.Unmarshal(respBytes, &out); err != nil {
		return out, fmt.Errorf("unmarshal heartbeat response: %w", err)
	}

	return out, nil
}
