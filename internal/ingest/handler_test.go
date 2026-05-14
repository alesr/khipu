package ingest

import (
	"context"
	"errors"
	"testing"

	"github.com/alesr/khipu/internal/series"
	"github.com/alesr/khipu/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	otelmetrics "go.opentelemetry.io/proto/otlp/metrics/v1"
)

var _ metricsStore = (*metricsStoreMock)(nil)

type metricsStoreMock struct {
	insertSeriesFunc func(context.Context, []store.SeriesRow) error
	insertGaugeFunc  func(context.Context, []store.GaugeRow) error
	insertSumFunc    func(context.Context, []store.SumRow) error
}

func (m *metricsStoreMock) InsertSeries(ctx context.Context, rows []store.SeriesRow) error {
	return m.insertSeriesFunc(ctx, rows)
}

func (m *metricsStoreMock) InsertGauge(ctx context.Context, rows []store.GaugeRow) error {
	return m.insertGaugeFunc(ctx, rows)
}

func (m *metricsStoreMock) InsertSum(ctx context.Context, rows []store.SumRow) error {
	return m.insertSumFunc(ctx, rows)
}

func newMetricsStoreMock() *metricsStoreMock {
	return &metricsStoreMock{
		insertSeriesFunc: func(context.Context, []store.SeriesRow) error { return nil },
		insertGaugeFunc:  func(context.Context, []store.GaugeRow) error { return nil },
		insertSumFunc:    func(context.Context, []store.SumRow) error { return nil },
	}
}

func TestHandler_Export(t *testing.T) {
	t.Parallel()

	ctx := context.TODO()

	tests := []struct {
		name                   string
		in                     *colmetricspb.ExportMetricsServiceRequest
		wantRejectedDataPoints int64
		wantErrMessage         string
	}{
		{
			name: "minimal payload",
			in: &colmetricspb.ExportMetricsServiceRequest{
				ResourceMetrics: []*otelmetrics.ResourceMetrics{
					{
						ScopeMetrics: []*otelmetrics.ScopeMetrics{},
						SchemaUrl:    "https://opentelemetry.io/schemas/1.27.0",
					},
				},
			},
		},
		{
			name: "gauge metric payload",
			in:   gaugeRequest(t, "svc", "cpu.usage", 42.0),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, closer := setupTestServer(t)
			defer closer()

			out, err := client.Export(ctx, tt.in)
			require.NoError(t, err)
			assert.Equal(t, tt.wantRejectedDataPoints, out.GetPartialSuccess().GetRejectedDataPoints())
			assert.Equal(t, tt.wantErrMessage, out.GetPartialSuccess().GetErrorMessage())
		})
	}
}

func TestHandler_Export_SeriesInsertBehavior(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                  string
		cache                 *series.Cache
		wantInsertSeriesCalls int
	}{
		{
			name:                  "cache enabled skips repeated series insert",
			cache:                 series.NewCache(100),
			wantInsertSeriesCalls: 1,
		},
		{
			name:                  "nil cache inserts series for each export",
			cache:                 nil,
			wantInsertSeriesCalls: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var insertSeriesCalls int
			storeMock := newMetricsStoreMock()
			storeMock.insertSeriesFunc = func(_ context.Context, rows []store.SeriesRow) error {
				if len(rows) > 0 {
					insertSeriesCalls++
				}
				return nil
			}

			handler := NewHandler(storeMock, tt.cache, noopLogger(t), newTestObservability(t))

			ctx := context.TODO()
			req := gaugeRequest(t, "svc", "cpu.usage", 1.0)

			_, err := handler.Export(ctx, req)
			require.NoError(t, err, "first export")

			_, err = handler.Export(ctx, req)
			require.NoError(t, err, "second export")

			assert.Equal(t, tt.wantInsertSeriesCalls, insertSeriesCalls)
		})
	}
}

func TestHandler_Export_StoreErrors(t *testing.T) {
	t.Parallel()

	storeErr := errors.New("clickhouse unavailable")

	tests := []struct {
		name      string
		setupMock func(*metricsStoreMock)
	}{
		{
			name: "series insert failure",
			setupMock: func(m *metricsStoreMock) {
				m.insertSeriesFunc = func(context.Context, []store.SeriesRow) error {
					return storeErr
				}
			},
		},
		{
			name: "data point insert failure",
			setupMock: func(m *metricsStoreMock) {
				m.insertGaugeFunc = func(context.Context, []store.GaugeRow) error {
					return storeErr
				}
				m.insertSumFunc = func(context.Context, []store.SumRow) error {
					return storeErr
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			storeMock := newMetricsStoreMock()
			tt.setupMock(storeMock)
			handler := NewHandler(storeMock, nil, noopLogger(t), newTestObservability(t))

			_, err := handler.Export(context.TODO(), gaugeRequest(t, "svc", "cpu.usage", 1.0))
			requireInternalStatus(t, err)
		})
	}
}
