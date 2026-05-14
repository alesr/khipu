package ingest

import (
	"fmt"
	"time"

	"github.com/alesr/khipu/internal/series"
	"github.com/alesr/khipu/internal/store"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

func serviceName(resource *resourcepb.Resource) string {
	if resource == nil {
		return ""
	}
	for _, attr := range resource.GetAttributes() {
		if attr.GetKey() == "service.name" {
			return attr.GetValue().GetStringValue()
		}
	}
	return ""
}

func kvToMap(attrs []*commonpb.KeyValue) map[string]string {
	m := make(map[string]string, len(attrs))
	for i := range attrs {
		m[attrs[i].GetKey()] = anyValueToString(attrs[i].GetValue())
	}
	return m
}

func anyValueToString(v *commonpb.AnyValue) string {
	if v == nil {
		return ""
	}
	switch v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return v.GetStringValue()
	case *commonpb.AnyValue_IntValue:
		return fmt.Sprintf("%d", v.GetIntValue())
	case *commonpb.AnyValue_DoubleValue:
		return fmt.Sprintf("%g", v.GetDoubleValue())
	case *commonpb.AnyValue_BoolValue:
		return fmt.Sprintf("%t", v.GetBoolValue())
	default:
		return fmt.Sprintf("%v", v)
	}
}

func nanosToTime(nanos uint64) time.Time {
	return time.Unix(0, int64(nanos))
}

func numberDataPointValue(dp *metricspb.NumberDataPoint) float64 {
	switch v := dp.GetValue().(type) {
	case *metricspb.NumberDataPoint_AsDouble:
		return v.AsDouble
	case *metricspb.NumberDataPoint_AsInt:
		return float64(v.AsInt)
	default:
		return 0
	}
}

// mapGaugeRows converts ResourceMetrics into series and gauge datapoint rows.
func mapGaugeRows(resourceMetrics []*metricspb.ResourceMetrics) ([]store.SeriesRow, []store.GaugeRow) {
	var dataRows []store.GaugeRow
	seen := make(map[series.ID]struct{})

	var seriesRows []store.SeriesRow
	now := time.Now()

	for i := range resourceMetrics {
		rm := resourceMetrics[i]
		rs := rm.GetResource()

		svcName := serviceName(rs)
		resAttrs := kvToMap(rs.GetAttributes())
		resSchemaUrl := rm.GetSchemaUrl()
		scopeMetrics := rm.GetScopeMetrics()

		for j := range scopeMetrics {
			sm := rm.GetScopeMetrics()[j]

			scope := sm.GetScope()
			scopeAttrs := kvToMap(scope.GetAttributes())
			metrics := sm.GetMetrics()

			for k := range metrics {
				metric := sm.GetMetrics()[k]
				gauge := metric.GetGauge()
				if gauge == nil {
					continue
				}

				for l := range gauge.GetDataPoints() {
					dp := gauge.GetDataPoints()[l]
					dpAttrs := kvToMap(dp.GetAttributes())
					sid := series.ComputeID(resAttrs, scope.GetName(), scope.GetVersion(), metric.GetName(), dpAttrs)

					if _, ok := seen[sid]; !ok {
						seen[sid] = struct{}{}
						seriesRows = append(seriesRows, store.SeriesRow{
							SeriesID:              sid,
							ResourceAttributes:    resAttrs,
							ResourceSchemaUrl:     resSchemaUrl,
							ScopeName:             scope.GetName(),
							ScopeVersion:          scope.GetVersion(),
							ScopeAttributes:       scopeAttrs,
							ScopeDroppedAttrCount: scope.GetDroppedAttributesCount(),
							ScopeSchemaUrl:        sm.GetSchemaUrl(),
							ServiceName:           svcName,
							MetricName:            metric.GetName(),
							MetricDescription:     metric.GetDescription(),
							MetricUnit:            metric.GetUnit(),
							Attributes:            dpAttrs,
							LastSeenAt:            now,
						})
					}

					dataRows = append(dataRows, store.GaugeRow{
						SeriesID:      sid,
						StartTimeUnix: nanosToTime(dp.GetStartTimeUnixNano()),
						TimeUnix:      nanosToTime(dp.GetTimeUnixNano()),
						Value:         numberDataPointValue(dp),
						Flags:         dp.GetFlags(),
						Attributes:    dpAttrs,
					})
				}
			}
		}
	}
	return seriesRows, dataRows
}

// mapSumRows converts ResourceMetrics into series and sum datapoint rows.
func mapSumRows(resourceMetrics []*metricspb.ResourceMetrics) ([]store.SeriesRow, []store.SumRow) {
	var dataRows []store.SumRow
	seen := make(map[series.ID]struct{})

	var seriesRows []store.SeriesRow
	now := time.Now()

	for i := range resourceMetrics {
		rm := resourceMetrics[i]
		svcName := serviceName(rm.GetResource())
		resAttrs := kvToMap(rm.GetResource().GetAttributes())
		resSchemaUrl := rm.GetSchemaUrl()
		scopeMetrics := rm.GetScopeMetrics()

		for j := range scopeMetrics {
			sm := rm.GetScopeMetrics()[j]
			scope := sm.GetScope()
			scopeAttrs := kvToMap(scope.GetAttributes())
			metrics := sm.GetMetrics()

			for k := range metrics {
				metric := sm.GetMetrics()[k]

				sum := metric.GetSum()
				if sum == nil {
					continue
				}

				dataPoints := sum.GetDataPoints()

				for l := range dataPoints {
					dp := dataPoints[l]

					dpAttrs := kvToMap(dp.GetAttributes())
					sid := series.ComputeID(resAttrs, scope.GetName(), scope.GetVersion(), metric.GetName(), dpAttrs)

					if _, ok := seen[sid]; !ok {
						seen[sid] = struct{}{}
						seriesRows = append(seriesRows, store.SeriesRow{
							SeriesID:               sid,
							ResourceAttributes:     resAttrs,
							ResourceSchemaUrl:      resSchemaUrl,
							ScopeName:              scope.GetName(),
							ScopeVersion:           scope.GetVersion(),
							ScopeAttributes:        scopeAttrs,
							ScopeDroppedAttrCount:  scope.GetDroppedAttributesCount(),
							ScopeSchemaUrl:         sm.GetSchemaUrl(),
							ServiceName:            svcName,
							MetricName:             metric.GetName(),
							MetricDescription:      metric.GetDescription(),
							MetricUnit:             metric.GetUnit(),
							AggregationTemporality: int32(sum.GetAggregationTemporality()),
							IsMonotonic:            sum.GetIsMonotonic(),
							Attributes:             dpAttrs,
							LastSeenAt:             now,
						})
					}

					dataRows = append(dataRows, store.SumRow{
						GaugeRow: store.GaugeRow{
							SeriesID:      sid,
							StartTimeUnix: nanosToTime(dp.GetStartTimeUnixNano()),
							TimeUnix:      nanosToTime(dp.GetTimeUnixNano()),
							Value:         numberDataPointValue(dp),
							Flags:         dp.GetFlags(),
							Attributes:    dpAttrs,
						},
					})
				}
			}
		}
	}
	return seriesRows, dataRows
}
