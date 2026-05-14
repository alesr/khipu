package ingest

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

const testMaxRecvMsgSize = 16 * 1024 * 1024

func TestE2E_GRPCToClickHouse(t *testing.T) {
	s, client, cleanup := setupIntegration(t)
	defer cleanup()

	ctx := context.TODO()
	now := uint64(time.Now().UnixNano())

	_, err := client.Export(ctx, &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{
			{
				Resource: &resourcepb.Resource{
					Attributes: []*commonpb.KeyValue{
						{
							Key: "service.name", Value: &commonpb.AnyValue{
								Value: &commonpb.AnyValue_StringValue{
									StringValue: "e2e-service",
								},
							},
						},
					},
				},
				ScopeMetrics: []*metricspb.ScopeMetrics{
					{
						Scope: &commonpb.InstrumentationScope{Name: "e2e-scope"},
						Metrics: []*metricspb.Metric{
							{
								Name: "e2e.gauge",
								Data: &metricspb.Metric_Gauge{
									Gauge: &metricspb.Gauge{
										DataPoints: []*metricspb.NumberDataPoint{
											{
												TimeUnixNano: now,
												Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: 99.9},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	})
	require.NoError(t, err, "exporting metrics via grpc")

	var (
		svcName    string
		metricName string
	)

	err = s.Conn().QueryRow(ctx,
		"SELECT ServiceName, MetricName FROM metric_series FINAL WHERE MetricName = 'e2e.gauge'",
	).Scan(&svcName, &metricName)

	require.NoError(t, err, "querying metric_series")
	assert.Equal(t, "e2e-service", svcName)

	var value float64
	err = s.Conn().QueryRow(ctx, "SELECT Value FROM otel_metrics_gauge").Scan(&value)
	require.NoError(t, err, "querying gauge")
	assert.Equal(t, 99.9, value)
}

func TestE2E_SeriesIDConsistency(t *testing.T) {
	s, client, cleanup := setupIntegration(t)
	defer cleanup()

	ctx := context.TODO()
	now := uint64(time.Now().UnixNano())

	_, err := client.Export(ctx, &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{
			{
				Resource: &resourcepb.Resource{
					Attributes: []*commonpb.KeyValue{
						{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "consistency-svc"}}},
					},
				},
				ScopeMetrics: []*metricspb.ScopeMetrics{
					{
						Scope: &commonpb.InstrumentationScope{Name: "scope", Version: "1.0"},
						Metrics: []*metricspb.Metric{
							{
								Name: "test.metric",
								Data: &metricspb.Metric_Gauge{
									Gauge: &metricspb.Gauge{
										DataPoints: []*metricspb.NumberDataPoint{
											{TimeUnixNano: now, Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: 1.0}},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	})
	require.NoError(t, err, "exporting")

	var seriesID *big.Int
	err = s.Conn().QueryRow(ctx, "SELECT SeriesID FROM metric_series FINAL").Scan(&seriesID)
	require.NoError(t, err, "querying metric_series SeriesID")

	var gaugeSeriesID *big.Int
	err = s.Conn().QueryRow(ctx, "SELECT SeriesID FROM otel_metrics_gauge").Scan(&gaugeSeriesID)
	require.NoError(t, err, "querying gauge SeriesID")

	assert.Equal(t, 0, seriesID.Cmp(gaugeSeriesID), "SeriesID in metric_series and otel_metrics_gauge must match")
}

func TestE2E_SeriesCacheDedup(t *testing.T) {
	s, client, cleanup := setupIntegration(t)
	defer cleanup()

	ctx := context.TODO()

	req := &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{
			{
				Resource: &resourcepb.Resource{
					Attributes: []*commonpb.KeyValue{
						{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "cache-svc"}}},
					},
				},
				ScopeMetrics: []*metricspb.ScopeMetrics{
					{
						Scope: &commonpb.InstrumentationScope{Name: "scope"},
						Metrics: []*metricspb.Metric{
							{
								Name: "cache.test",
								Data: &metricspb.Metric_Gauge{
									Gauge: &metricspb.Gauge{
										DataPoints: []*metricspb.NumberDataPoint{
											{
												TimeUnixNano: uint64(time.Now().UnixNano()),
												Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: 1.0},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	for i := range 2 {
		_, err := client.Export(ctx, req)
		require.NoError(t, err, "export #%d", i+1)
	}

	// the cache must have suppressed the second series insert
	// after two exports of the same series, metric_series must contain exactly one row, not two.
	// without the cache, ReplacingMergeTree would eventually deduplicate,
	// but that happens asynchronously and would mask a broken cache.
	var count uint64
	err := s.Conn().QueryRow(ctx,
		"SELECT count() FROM metric_series FINAL WHERE MetricName = 'cache.test'",
	).Scan(&count)
	require.NoError(t, err, "querying metric_series")
	assert.Equal(t, uint64(1), count, "cache must prevent duplicate series inserts")
}

func TestE2E_ResourceAttributeChange(t *testing.T) {
	s, client, cleanup := setupIntegration(t)
	defer cleanup()

	ctx := context.TODO()
	now := uint64(time.Now().UnixNano())

	exportGauge := func(hostName string) {
		t.Helper()
		_, err := client.Export(ctx, &colmetricspb.ExportMetricsServiceRequest{
			ResourceMetrics: []*metricspb.ResourceMetrics{
				{
					Resource: &resourcepb.Resource{
						Attributes: []*commonpb.KeyValue{
							{
								Key: "service.name",
								Value: &commonpb.AnyValue{
									Value: &commonpb.AnyValue_StringValue{StringValue: "attr-change-svc"},
								},
							},
							{
								Key: "host.name",
								Value: &commonpb.AnyValue{
									Value: &commonpb.AnyValue_StringValue{StringValue: hostName},
								},
							},
						},
					},
					ScopeMetrics: []*metricspb.ScopeMetrics{
						{
							Scope: &commonpb.InstrumentationScope{Name: "scope"},
							Metrics: []*metricspb.Metric{
								{
									Name: "cpu.usage",
									Data: &metricspb.Metric_Gauge{
										Gauge: &metricspb.Gauge{
											DataPoints: []*metricspb.NumberDataPoint{
												{
													TimeUnixNano: now,
													Value: &metricspb.NumberDataPoint_AsDouble{
														AsDouble: 1.0,
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		})
		require.NoError(t, err, "exporting with host=%s", hostName)
	}

	// two exports with different host.name, different
	// resource attributes → different series IDs
	exportGauge("host-a")
	exportGauge("host-b")

	var count uint64

	err := s.Conn().QueryRow(ctx,
		"SELECT count() FROM metric_series FINAL WHERE MetricName = 'cpu.usage'",
	).Scan(&count)
	require.NoError(t, err, "querying metric_series")
	assert.Equal(t, uint64(2), count, "expected 2 distinct series (one per host)")
}

func TestE2E_SumMetric(t *testing.T) {
	s, client, cleanup := setupIntegration(t)
	defer cleanup()

	ctx := context.TODO()
	now := uint64(time.Now().UnixNano())

	_, err := client.Export(ctx, &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{
			{
				Resource: &resourcepb.Resource{
					Attributes: []*commonpb.KeyValue{
						{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "sum-svc"}}},
					},
				},
				ScopeMetrics: []*metricspb.ScopeMetrics{
					{
						Scope: &commonpb.InstrumentationScope{Name: "scope"},
						Metrics: []*metricspb.Metric{
							{
								Name: "http.requests",
								Data: &metricspb.Metric_Sum{
									Sum: &metricspb.Sum{
										AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
										IsMonotonic:            true,
										DataPoints: []*metricspb.NumberDataPoint{
											{
												TimeUnixNano: now,
												Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: 500},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	})
	require.NoError(t, err, "exporting sum")

	var metricName string
	err = s.Conn().QueryRow(ctx,
		"SELECT MetricName FROM metric_series FINAL WHERE MetricName = 'http.requests'",
	).Scan(&metricName)
	require.NoError(t, err, "querying metric_series")

	var (
		value       float64
		aggTemp     int32
		isMonotonic bool
	)

	err = s.Conn().QueryRow(ctx, "SELECT Value FROM otel_metrics_sum").Scan(&value)
	require.NoError(t, err, "querying sum value")
	assert.Equal(t, float64(500), value)

	err = s.Conn().QueryRow(ctx,
		"SELECT AggregationTemporality, IsMonotonic FROM metric_series FINAL WHERE MetricName = 'http.requests'",
	).Scan(&aggTemp, &isMonotonic)
	require.NoError(t, err, "querying series metadata")
	assert.Equal(t, int32(2), aggTemp)
	assert.True(t, isMonotonic)
}
