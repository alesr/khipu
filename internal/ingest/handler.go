package ingest

import (
	"context"
	"log/slog"

	"github.com/alesr/khipu/internal/series"
	"github.com/alesr/khipu/internal/store"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ colmetricspb.MetricsServiceServer = (*Handler)(nil)

type metricsStore interface {
	InsertSeries(ctx context.Context, rows []store.SeriesRow) error
	InsertGauge(ctx context.Context, rows []store.GaugeRow) error
	InsertSum(ctx context.Context, rows []store.SumRow) error
}

// Handler implements the OTLP MetricsService gRPC handler.
type Handler struct {
	store  metricsStore
	cache  *series.Cache
	logger *slog.Logger
	obs    Observability
	colmetricspb.UnimplementedMetricsServiceServer
}

func NewHandler(ms metricsStore, cache *series.Cache, logger *slog.Logger, obs Observability) *Handler {
	return &Handler{
		store:  ms,
		cache:  cache,
		logger: logger.WithGroup("ingest_handler"),
		obs:    obs,
	}
}

// Export receives OTLP metrics, extracts series metadata, and stores both series and data points in ClickHouse.
func (h *Handler) Export(ctx context.Context, request *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	h.obs.MetricsReceivedCounter.Add(ctx, 1)

	// TODO(alesr): input validation

	rm := request.GetResourceMetrics()

	_, spanMap := h.obs.Tracer.Start(ctx, "export.map")
	gaugeSeries, gaugeRows := mapGaugeRows(rm)
	sumSeries, sumRows := mapSumRows(rm)
	spanMap.End()

	h.obs.ExportDatapointsHist.Record(ctx, int64(len(gaugeRows)+len(sumRows)))

	allSeries := deduplicateSeries(gaugeSeries, sumSeries)
	newSeries := h.filterNewSeries(ctx, allSeries)

	if err := h.insertSeries(ctx, newSeries); err != nil {
		return nil, err
	}

	if err := h.insertDatapoints(ctx, gaugeRows, sumRows); err != nil {
		return nil, err
	}

	// update cache only after both phases succeed, avoids caching series
	// whose data points failed to insert
	if h.cache != nil {
		for _, sr := range newSeries {
			h.cache.Add(sr.SeriesID)
		}
	}
	return &colmetricspb.ExportMetricsServiceResponse{}, nil
}

// insertSeries must run before insertDatapoints; dictGet relies on series rows existing.
func (h *Handler) insertSeries(ctx context.Context, rows []store.SeriesRow) error {
	if len(rows) == 0 {
		return nil
	}

	seriesCtx, span := h.obs.Tracer.Start(ctx, "export.insert_series")
	defer span.End()

	if err := h.store.InsertSeries(seriesCtx, rows); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
		h.obs.ExportErrorsCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("error.type", "series_insert")))
		h.logger.ErrorContext(ctx, "Failed to insert series", slog.Int("count", len(rows)), slog.String("error", err.Error()))
		return status.Errorf(codes.Internal, "inserting series: %v", err)
	}

	h.obs.SeriesInsertedCounter.Add(ctx, int64(len(rows)))
	return nil
}

func (h *Handler) insertDatapoints(ctx context.Context, gaugeRows []store.GaugeRow, sumRows []store.SumRow) error {
	if len(gaugeRows) == 0 && len(sumRows) == 0 {
		return nil
	}

	dpCtx, span := h.obs.Tracer.Start(ctx, "export.insert_datapoints")
	defer span.End()

	g, gctx := errgroup.WithContext(dpCtx)
	if len(gaugeRows) > 0 {
		g.Go(func() error { return h.store.InsertGauge(gctx, gaugeRows) })
	}
	if len(sumRows) > 0 {
		g.Go(func() error { return h.store.InsertSum(gctx, sumRows) })
	}

	if err := g.Wait(); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
		h.obs.ExportErrorsCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("error.type", "datapoint_insert")))
		h.logger.ErrorContext(ctx, "Failed to insert data points", slog.String("error", err.Error()))
		return status.Errorf(codes.Internal, "inserting data points: %v", err)
	}
	return nil
}

func deduplicateSeries(slices ...[]store.SeriesRow) []store.SeriesRow {
	seen := make(map[series.ID]struct{})
	var result []store.SeriesRow

	for i := range slices {
		for j := range slices[i] {
			if _, ok := seen[slices[i][j].SeriesID]; !ok {
				seen[slices[i][j].SeriesID] = struct{}{}
				result = append(result, slices[i][j])
			}
		}
	}
	return result
}

func (h *Handler) filterNewSeries(ctx context.Context, allSeries []store.SeriesRow) []store.SeriesRow {
	if h.cache == nil {
		return allSeries
	}

	var (
		newSeries []store.SeriesRow
		cacheHits int64
	)

	for _, sr := range allSeries {
		if h.cache.Contains(sr.SeriesID) {
			cacheHits++
		} else {
			newSeries = append(newSeries, sr)
		}
	}

	if cacheHits > 0 {
		h.obs.SeriesCacheHitsCounter.Add(ctx, cacheHits)
	}
	return newSeries
}
