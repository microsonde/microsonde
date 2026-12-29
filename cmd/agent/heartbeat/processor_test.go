package heartbeat_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"time"
	"uuid"

	"github.com/microsonde/microsonde/cmd/agent/heartbeat"
	"github.com/microsonde/microsonde/cmd/agent/sysinfo"
	"github.com/microsonde/microsonde/internal/api"
	"github.com/microsonde/microsonde/internal/apitest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

func TestProcessor_Run(t *testing.T) {
	t.Parallel()

	const (
		interval    = 20 * time.Millisecond
		gracePeriod = 60 * time.Millisecond
		backoff     = 80 * time.Millisecond
	)

	cfg := heartbeat.Settings{
		AgentID:      uuid.New(),
		AgentVersion: "1.2.3",
		DeviceMetadata: &sysinfo.HostInfo{
			Hostname: "node-1",
			OS:       "linux",
			Arch:     "amd64",
		},
	}
	metrics := sysinfo.Metrics{CPUPercent: 10, MemTotalBytes: 100, MemUsedBytes: 50}
	wantMetrics := &api.SystemMetrics{CpuPercent: 10, MemTotalBytes: 100, MemUsedBytes: 50}
	logger := slog.New(slog.DiscardHandler)
	okResp := func(backoff int64) *api.PostV1AgentHeartbeatResponse {
		return &api.PostV1AgentHeartbeatResponse{
			HTTPResponse: &http.Response{StatusCode: http.StatusOK},
			JSON200:      &api.HeartbeatResponse{Backoff: backoff},
		}
	}

	t.Run("sends heartbeat with metrics and stops on cancel", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var got api.PostV1AgentHeartbeatJSONRequestBody

		mockClient := apitest.NewMockClientWithResponsesInterface(t)
		mockClient.EXPECT().
			PostV1AgentHeartbeatWithResponse(mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, body api.PostV1AgentHeartbeatJSONRequestBody, _ ...api.RequestEditorFn) (*api.PostV1AgentHeartbeatResponse, error) {
				got = body
				cancel()

				return okResp(0), nil
			}).
			Once()

		p := heartbeat.NewProcessor(mockClient, cfg, logger, func(context.Context) (*sysinfo.Metrics, error) {
			return &metrics, nil
		})

		assert.ErrorIs(t, p.Run(ctx, interval, gracePeriod), context.Canceled)

		assert.Equal(t, cfg.AgentID, got.AgentId)
		assert.Equal(t, cfg.AgentVersion, got.AgentVersion)
		assert.Equal(t, cfg.DeviceMetadata.Hostname, *got.Hostname)
		assert.Equal(t, &cfg.DeviceMetadata.OS, got.Os)
		assert.Equal(t, &cfg.DeviceMetadata.Arch, got.Arch)
		assert.Equal(t, interval.Nanoseconds(), got.Interval)
		assert.Equal(t, gracePeriod.Nanoseconds(), got.GracePeriod)
		assert.Equal(t, wantMetrics, got.Metrics)
		assert.NotNil(t, got.Uptime)
		assert.Positive(t, *got.Uptime)
	})

	t.Run("continues sending when metrics collector fails", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var got api.PostV1AgentHeartbeatJSONRequestBody

		mockClient := apitest.NewMockClientWithResponsesInterface(t)
		mockClient.EXPECT().
			PostV1AgentHeartbeatWithResponse(mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, body api.PostV1AgentHeartbeatJSONRequestBody, _ ...api.RequestEditorFn) (*api.PostV1AgentHeartbeatResponse, error) {
				got = body
				cancel()

				return okResp(0), nil
			}).
			Once()

		p := heartbeat.NewProcessor(mockClient, cfg, logger, func(context.Context) (*sysinfo.Metrics, error) {
			return nil, errors.New("metrics unavailable")
		})

		assert.ErrorIs(t, p.Run(ctx, interval, gracePeriod), context.Canceled)
		assert.Nil(t, got.Metrics)
	})

	t.Run("retries on transient failures", func(t *testing.T) {
		t.Parallel()

		retryCases := []struct {
			name string
			resp *api.PostV1AgentHeartbeatResponse
			err  error
		}{
			{
				name: "client error",
				err:  errors.New("connection refused"),
			}, {
				name: "400 with message",
				resp: &api.PostV1AgentHeartbeatResponse{
					HTTPResponse: &http.Response{
						StatusCode: http.StatusBadRequest,
					},
					JSON400: &api.ErrorResponse{
						Message: "invalid payload",
					},
				},
			}, {
				name: "429 with message",
				resp: &api.PostV1AgentHeartbeatResponse{
					HTTPResponse: &http.Response{
						StatusCode: http.StatusTooManyRequests,
					},
					JSON429: &api.ErrorResponse{
						Message: "rate limited",
					},
				},
			}, {
				name: "503 without error message",
				resp: &api.PostV1AgentHeartbeatResponse{
					HTTPResponse: &http.Response{
						StatusCode: http.StatusServiceUnavailable,
					},
				},
			},
		}

		for _, tt := range retryCases {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				mockClient := apitest.NewMockClientWithResponsesInterface(t)
				mockClient.EXPECT().
					PostV1AgentHeartbeatWithResponse(mock.Anything, mock.Anything).
					Return(tt.resp, tt.err).
					Once()
				mockClient.EXPECT().
					PostV1AgentHeartbeatWithResponse(mock.Anything, mock.Anything).
					Run(func(context.Context, api.PostV1AgentHeartbeatJSONRequestBody, ...api.RequestEditorFn) {
						cancel()
					}).
					Return(okResp(0), nil).
					Once()

				p := heartbeat.NewProcessor(mockClient, cfg, logger, sysinfo.NoopMetrics)
				assert.ErrorIs(t, p.Run(ctx, interval, gracePeriod), context.Canceled)
			})
		}
	})

	t.Run("respects backoff", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var firstCall, secondCall time.Time

		mockClient := apitest.NewMockClientWithResponsesInterface(t)
		mockClient.EXPECT().
			PostV1AgentHeartbeatWithResponse(mock.Anything, mock.Anything).
			RunAndReturn(func(context.Context, api.PostV1AgentHeartbeatJSONRequestBody, ...api.RequestEditorFn) (*api.PostV1AgentHeartbeatResponse, error) {
				firstCall = time.Now()

				return okResp(int64(backoff)), nil
			}).
			Once()
		mockClient.EXPECT().
			PostV1AgentHeartbeatWithResponse(mock.Anything, mock.Anything).
			RunAndReturn(func(context.Context, api.PostV1AgentHeartbeatJSONRequestBody, ...api.RequestEditorFn) (*api.PostV1AgentHeartbeatResponse, error) {
				secondCall = time.Now()
				cancel()

				return okResp(0), nil
			}).
			Once()

		p := heartbeat.NewProcessor(mockClient, cfg, logger, sysinfo.NoopMetrics)

		assert.ErrorIs(t, p.Run(ctx, interval, gracePeriod), context.Canceled)
		assert.GreaterOrEqual(t, secondCall.Sub(firstCall), interval+backoff-10*time.Millisecond)
	})
}
