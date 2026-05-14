package store

import (
	"time"

	"github.com/alesr/khipu/internal/series"
)

type SeriesRow struct {
	SeriesID               series.ID
	ResourceAttributes     map[string]string
	ResourceSchemaUrl      string
	ScopeName              string
	ScopeVersion           string
	ScopeAttributes        map[string]string
	ScopeDroppedAttrCount  uint32
	ScopeSchemaUrl         string
	ServiceName            string
	MetricName             string
	MetricDescription      string
	MetricUnit             string
	AggregationTemporality int32
	IsMonotonic            bool
	Attributes             map[string]string
	LastSeenAt             time.Time
}

type GaugeRow struct {
	SeriesID      series.ID
	StartTimeUnix time.Time
	TimeUnix      time.Time
	Value         float64
	Flags         uint32
	Attributes    map[string]string
}

// AggregationTemporality and IsMonotonic are per-series, stored in metric_series.
type SumRow struct {
	GaugeRow
}
