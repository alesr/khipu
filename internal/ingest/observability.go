package ingest

import (
	"fmt"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const instrumentationName = "github.com/alesr/khipu"

// Observability holds telemetry instruments for the ingest handler.
type Observability struct {
	Tracer                 trace.Tracer
	MetricsReceivedCounter metric.Int64Counter
	SeriesInsertedCounter  metric.Int64Counter
	SeriesCacheHitsCounter metric.Int64Counter
	ExportErrorsCounter    metric.Int64Counter
	ExportDatapointsHist   metric.Int64Histogram
}

func NewObservability(meter metric.Meter, tracer trace.Tracer) (Observability, error) {
	metricsReceivedCounter, err := meter.Int64Counter(
		"khipu.metrics.received",
		metric.WithDescription("The number of Export requests received"),
		metric.WithUnit("{request}"),
	)
	if err != nil {
		return Observability{}, fmt.Errorf("could not create metrics received counter: %w", err)
	}

	seriesInsertedCounter, err := meter.Int64Counter(
		"khipu.series.inserted",
		metric.WithDescription("New series inserted (cache misses)"),
		metric.WithUnit("{series}"),
	)
	if err != nil {
		return Observability{}, fmt.Errorf("could not create series inserted counter: %w", err)
	}

	seriesCacheHitsCounter, err := meter.Int64Counter(
		"khipu.series.cache_hits",
		metric.WithDescription("Series cache hits (skipped inserts)"),
		metric.WithUnit("{series}"),
	)
	if err != nil {
		return Observability{}, fmt.Errorf("could not create series cache hits counter: %w", err)
	}

	exportErrorsCounter, err := meter.Int64Counter(
		"khipu.export.errors",
		metric.WithDescription("Export errors"),
		metric.WithUnit("{error}"),
	)
	if err != nil {
		return Observability{}, fmt.Errorf("could not create export errors counter: %w", err)
	}

	exportDatapointsHist, err := meter.Int64Histogram(
		"khipu.export.datapoints",
		metric.WithDescription("Data points per Export request"),
		metric.WithUnit("{datapoint}"),
	)
	if err != nil {
		return Observability{}, fmt.Errorf("could not create export datapoints histogram: %w", err)
	}

	return Observability{
		Tracer:                 tracer,
		MetricsReceivedCounter: metricsReceivedCounter,
		SeriesInsertedCounter:  seriesInsertedCounter,
		SeriesCacheHitsCounter: seriesCacheHitsCounter,
		ExportErrorsCounter:    exportErrorsCounter,
		ExportDatapointsHist:   exportDatapointsHist,
	}, nil
}
