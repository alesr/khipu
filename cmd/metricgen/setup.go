package main

import (
	"fmt"
	"math/rand/v2"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

// buildRequest constructs an ExportMetricsServiceRequest with gauge and sum metrics for each simulated service.
func buildRequest(numServices int) *colmetricspb.ExportMetricsServiceRequest {
	now := uint64(time.Now().UnixNano())
	start := uint64(time.Now().Add(-time.Minute).UnixNano())

	rms := make([]*metricspb.ResourceMetrics, 0, numServices)

	for i := range numServices {
		svc := serviceNames[i%len(serviceNames)]
		host := hostNames[i%len(hostNames)]

		rms = append(rms, &metricspb.ResourceMetrics{
			SchemaUrl: otelSchemaURL,
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{
					strAttr("service.name", svc),
					strAttr("host.name", host),
					strAttr("deployment.environment", "dev"),
				},
			},
			ScopeMetrics: []*metricspb.ScopeMetrics{
				{
					SchemaUrl: otelSchemaURL,
					Scope: &commonpb.InstrumentationScope{
						Name:    "metricgen",
						Version: "1.0.0",
					},
					Metrics: []*metricspb.Metric{
						cpuGauge(now),
						memoryGauge(now),
						httpRequestsSum(now, start),
						errorsSum(now, start),
					},
				},
			},
		})
	}
	return &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: rms}
}

func cpuGauge(now uint64) *metricspb.Metric {
	return &metricspb.Metric{
		Name:        "cpu.usage",
		Description: "CPU usage percentage",
		Unit:        "%",
		Data: &metricspb.Metric_Gauge{
			Gauge: &metricspb.Gauge{
				DataPoints: []*metricspb.NumberDataPoint{
					{
						TimeUnixNano: now,
						Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: rand.Float64() * 100},
						Attributes: []*commonpb.KeyValue{
							strAttr("cpu", fmt.Sprintf("%d", rand.IntN(4))),
						},
					},
				},
			},
		},
	}
}

const maxMemBytes = 8 * 1024 * 1024 * 1024 // 8 GiB

func memoryGauge(now uint64) *metricspb.Metric {
	return &metricspb.Metric{
		Name:        "memory.usage",
		Description: "Memory usage in bytes",
		Unit:        "By",
		Data: &metricspb.Metric_Gauge{
			Gauge: &metricspb.Gauge{
				DataPoints: []*metricspb.NumberDataPoint{
					{
						TimeUnixNano: now,
						Value: &metricspb.NumberDataPoint_AsDouble{
							AsDouble: float64(rand.IntN(maxMemBytes)),
						},
					},
				},
			},
		},
	}
}

func httpRequestsSum(now, start uint64) *metricspb.Metric {
	return &metricspb.Metric{
		Name:        "http.requests.total",
		Description: "Total HTTP requests",
		Unit:        "{request}",
		Data: &metricspb.Metric_Sum{
			Sum: &metricspb.Sum{
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
				IsMonotonic:            true,
				DataPoints: []*metricspb.NumberDataPoint{
					{
						StartTimeUnixNano: start,
						TimeUnixNano:      now,
						Value: &metricspb.NumberDataPoint_AsDouble{
							AsDouble: float64(rand.IntN(10000)),
						},
						Attributes: []*commonpb.KeyValue{
							strAttr("http.method", httpMethods[rand.IntN(len(httpMethods))]),
							strAttr("http.status_code", httpStatuses[rand.IntN(len(httpStatuses))]),
						},
					},
				},
			},
		},
	}
}

func errorsSum(now, start uint64) *metricspb.Metric {
	return &metricspb.Metric{
		Name:        "errors.total",
		Description: "Total errors",
		Unit:        "{error}",
		Data: &metricspb.Metric_Sum{
			Sum: &metricspb.Sum{
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
				IsMonotonic:            true,
				DataPoints: []*metricspb.NumberDataPoint{
					{
						StartTimeUnixNano: start,
						TimeUnixNano:      now,
						Value: &metricspb.NumberDataPoint_AsDouble{
							AsDouble: float64(rand.IntN(100)),
						},
						Attributes: []*commonpb.KeyValue{
							strAttr("error.type", errorTypes[rand.IntN(len(errorTypes))]),
						},
					},
				},
			},
		},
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
