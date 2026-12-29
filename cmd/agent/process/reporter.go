package process

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"uuid"
)

type (
	EventStatus string

	Event struct {
		AgentID    uuid.UUID   `json:"agent_id"`
		RunID      uuid.UUID   `json:"run_id"`
		Status     EventStatus `json:"status"`
		ExitCode   *int32      `json:"exit_code,omitempty"`
		DurationMS *int64      `json:"duration_ms,omitempty"`
		OutputTail *string     `json:"output_tail,omitempty"`
	}

	EventReporter interface {
		ReportEvent(ctx context.Context, event Event) error
	}

	HTTPReporter struct {
		client   *http.Client
		endpoint string
		token    string
	}
)

const (
	StatusStarted  EventStatus = "started"
	StatusFinished EventStatus = "finished"
)

func NewHTTPReporter(client *http.Client, endpoint, token string) *HTTPReporter {
	return &HTTPReporter{
		client:   client,
		endpoint: strings.TrimRight(endpoint, "/"),
		token:    token,
	}
}

func (r *HTTPReporter) ReportEvent(ctx context.Context, event Event) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	url := fmt.Sprintf("%s/v1/agent/jobs/%s/events", r.endpoint, event.AgentID.String())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+r.token)

	resp, err := r.client.Do(req)
	if err != nil {
		return fmt.Errorf("execute request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil
	}

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if msg := strings.TrimSpace(string(body)); msg != "" {
		return fmt.Errorf("unexpected status %s: %s", resp.Status, msg)
	}

	return fmt.Errorf("unexpected status %s", resp.Status)
}
