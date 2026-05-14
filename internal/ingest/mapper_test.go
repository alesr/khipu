package ingest

import (
	"testing"
	"time"

	"github.com/alesr/khipu/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

func TestMapGaugeRows(t *testing.T) {
	t.Parallel()

	now := uint64(time.Now().UnixNano())

	tests := []struct {
		name  string
		input []*metricspb.ResourceMetrics
		check func(*testing.T, []store.SeriesRow, []store.GaugeRow)
	}{
		{
			name: "returns series and data points",
			input: []*metricspb.ResourceMetrics{
				buildGaugeResourceMetrics(
					resourceWithService("svc"),
					testScope("scope", "1.0"),
					"cpu.usage",
					numberDataPoint(now, 42.5, strAttr("cpu", "0")),
				),
			},
			check: func(t *testing.T, seriesRows []store.SeriesRow, gaugeRows []store.GaugeRow) {
				t.Helper()
				require.Len(t, seriesRows, 1)
				require.Len(t, gaugeRows, 1)
				assert.Equal(t, "cpu.usage", seriesRows[0].MetricName)
				assert.Equal(t, "svc", seriesRows[0].ServiceName)
				assert.Equal(t, 42.5, gaugeRows[0].Value)
				assert.Equal(t, seriesRows[0].SeriesID, gaugeRows[0].SeriesID)
			},
		},
		{
			name: "deduplicates series per batch",
			input: []*metricspb.ResourceMetrics{
				buildGaugeResourceMetrics(
					resourceWithService("svc"),
					testScope("scope", "1.0"),
					"cpu.usage",
					numberDataPoint(now, 1.0),
					numberDataPoint(now+1000, 2.0),
				),
			},
			check: func(t *testing.T, seriesRows []store.SeriesRow, gaugeRows []store.GaugeRow) {
				t.Helper()
				assert.Len(t, seriesRows, 1)
				assert.Len(t, gaugeRows, 2)
				assert.Equal(t, gaugeRows[0].SeriesID, gaugeRows[1].SeriesID)
			},
		},
		{
			name: "handles nil resource",
			input: []*metricspb.ResourceMetrics{
				buildGaugeResourceMetrics(
					nil,
					testScope("scope", ""),
					"test",
					numberDataPoint(now, 1.0),
				),
			},
			check: func(t *testing.T, seriesRows []store.SeriesRow, gaugeRows []store.GaugeRow) {
				t.Helper()
				require.Len(t, seriesRows, 1)
				require.Len(t, gaugeRows, 1)
				assert.Empty(t, seriesRows[0].ServiceName)
			},
		},
		{
			name:  "empty input",
			input: nil,
			check: func(t *testing.T, seriesRows []store.SeriesRow, gaugeRows []store.GaugeRow) {
				t.Helper()
				assert.Empty(t, seriesRows)
				assert.Empty(t, gaugeRows)
			},
		},
		{
			name: "ignores non-gauge metrics",
			input: []*metricspb.ResourceMetrics{
				buildSumResourceMetrics(
					resourceWithService("svc"),
					testScope("scope", "1.0"),
					"http.requests",
					metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
					true,
					numberDataPoint(now, 100),
				),
			},
			check: func(t *testing.T, seriesRows []store.SeriesRow, gaugeRows []store.GaugeRow) {
				t.Helper()
				assert.Empty(t, seriesRows)
				assert.Empty(t, gaugeRows)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			seriesRows, gaugeRows := mapGaugeRows(tt.input)
			tt.check(t, seriesRows, gaugeRows)
		})
	}
}

func TestMapSumRows(t *testing.T) {
	t.Parallel()

	now := uint64(time.Now().UnixNano())

	tests := []struct {
		name  string
		input []*metricspb.ResourceMetrics
		check func(*testing.T, []store.SeriesRow, []store.SumRow)
	}{
		{
			name: "returns series and data points",
			input: []*metricspb.ResourceMetrics{
				buildSumResourceMetrics(
					resourceWithService("svc"),
					testScope("scope", "1.0"),
					"http.requests",
					metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
					true,
					numberDataPoint(now, 100),
				),
			},
			check: func(t *testing.T, seriesRows []store.SeriesRow, sumRows []store.SumRow) {
				t.Helper()
				require.Len(t, seriesRows, 1)
				require.Len(t, sumRows, 1)
				assert.Equal(t, int32(metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE), seriesRows[0].AggregationTemporality)
				assert.True(t, seriesRows[0].IsMonotonic)
			},
		},
		{
			name: "deduplicates series per batch",
			input: []*metricspb.ResourceMetrics{
				buildSumResourceMetrics(
					resourceWithService("svc"),
					testScope("scope", "1.0"),
					"http.requests",
					metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
					true,
					numberDataPoint(now, 1.0),
					numberDataPoint(now+1000, 2.0),
				),
			},
			check: func(t *testing.T, seriesRows []store.SeriesRow, sumRows []store.SumRow) {
				t.Helper()
				assert.Len(t, seriesRows, 1)
				assert.Len(t, sumRows, 2)
				assert.Equal(t, sumRows[0].SeriesID, sumRows[1].SeriesID)
			},
		},
		{
			name:  "empty input",
			input: nil,
			check: func(t *testing.T, seriesRows []store.SeriesRow, sumRows []store.SumRow) {
				t.Helper()
				assert.Empty(t, seriesRows)
				assert.Empty(t, sumRows)
			},
		},
		{
			name: "ignores non-sum metrics",
			input: []*metricspb.ResourceMetrics{
				buildGaugeResourceMetrics(
					resourceWithService("svc"),
					testScope("scope", "1.0"),
					"cpu.usage",
					numberDataPoint(now, 42.5),
				),
			},
			check: func(t *testing.T, seriesRows []store.SeriesRow, sumRows []store.SumRow) {
				t.Helper()
				assert.Empty(t, seriesRows)
				assert.Empty(t, sumRows)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			seriesRows, sumRows := mapSumRows(tt.input)
			tt.check(t, seriesRows, sumRows)
		})
	}
}

func buildGaugeResourceMetrics(
	resource *resourcepb.Resource,
	scope *commonpb.InstrumentationScope,
	metricName string,
	points ...*metricspb.NumberDataPoint,
) *metricspb.ResourceMetrics {
	return &metricspb.ResourceMetrics{
		Resource: resource,
		ScopeMetrics: []*metricspb.ScopeMetrics{
			{
				Scope: scope,
				Metrics: []*metricspb.Metric{
					{
						Name: metricName,
						Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: points}},
					},
				},
			},
		},
	}
}

func buildSumResourceMetrics(
	resource *resourcepb.Resource,
	scope *commonpb.InstrumentationScope,
	metricName string,
	temporality metricspb.AggregationTemporality,
	isMonotonic bool,
	points ...*metricspb.NumberDataPoint,
) *metricspb.ResourceMetrics {
	return &metricspb.ResourceMetrics{
		Resource: resource,
		ScopeMetrics: []*metricspb.ScopeMetrics{
			{
				Scope: scope,
				Metrics: []*metricspb.Metric{
					{
						Name: metricName,
						Data: &metricspb.Metric_Sum{
							Sum: &metricspb.Sum{
								AggregationTemporality: temporality,
								IsMonotonic:            isMonotonic,
								DataPoints:             points,
							},
						},
					},
				},
			},
		},
	}
}

func resourceWithService(serviceName string) *resourcepb.Resource {
	return &resourcepb.Resource{
		Attributes: []*commonpb.KeyValue{strAttr("service.name", serviceName)},
	}
}

func testScope(name, version string) *commonpb.InstrumentationScope {
	return &commonpb.InstrumentationScope{Name: name, Version: version}
}

func numberDataPoint(ts uint64, value float64, attrs ...*commonpb.KeyValue) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		TimeUnixNano: ts,
		Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: value},
		Attributes:   attrs,
	}
}

func strAttr(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key: key,
		Value: &commonpb.AnyValue{
			Value: &commonpb.AnyValue_StringValue{StringValue: value},
		},
	}
}
