package clickhouse

// metric_series is the lookup table for metric series metadata.
// ReplacingMergeTree deduplicates on (MetricName, SeriesID), keeping the row with the latest LastSeenAt.
// MetricName leads the key so queries filtering by metric name use the primary index prefix.
const createMetricSeriesTableSQL = `
CREATE TABLE IF NOT EXISTS metric_series (
    SeriesID UInt128 CODEC(ZSTD(1)),
    ResourceAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    ResourceSchemaUrl String CODEC(ZSTD(1)),
    ScopeName String CODEC(ZSTD(1)),
    ScopeVersion String CODEC(ZSTD(1)),
    ScopeAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    ScopeDroppedAttrCount UInt32 CODEC(ZSTD(1)),
    ScopeSchemaUrl String CODEC(ZSTD(1)),
    ServiceName LowCardinality(String) CODEC(ZSTD(1)),
    MetricName LowCardinality(String) CODEC(ZSTD(1)),
    MetricDescription String CODEC(ZSTD(1)),
    MetricUnit LowCardinality(String) CODEC(ZSTD(1)),
    AggregationTemporality Int32 CODEC(ZSTD(1)),
    IsMonotonic Bool CODEC(ZSTD(1)),
    Attributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    LastSeenAt DateTime64(9) CODEC(Delta(8), ZSTD(1)),

    INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_attr_value mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_key mapKeys(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_value mapValues(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_key mapKeys(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE ReplacingMergeTree(LastSeenAt)
ORDER BY (MetricName, SeriesID)
SETTINGS index_granularity = 8192;
`

// metric_series_dict provides in-memory dictionary lookups for series metadata.
// Eliminates JOINs at query time. Auto-refreshes from metric_series every 30-60s.
const createMetricSeriesDictSQL = `
CREATE DICTIONARY IF NOT EXISTS metric_series_dict (
    SeriesID UInt128,
    ServiceName String,
    MetricName String,
    MetricUnit String,
    AggregationTemporality Int32,
    IsMonotonic Bool,
    LastSeenAt DateTime64(9)
)
PRIMARY KEY SeriesID
SOURCE(CLICKHOUSE(TABLE 'metric_series' DB currentDatabase() USER '%s' PASSWORD '%s'))
LAYOUT(COMPLEX_KEY_HASHED())
LIFETIME(MIN 30 MAX 60);
`

// Data point tables store only SeriesID + timestamps + values.
// ORDER BY (toStartOfHour(TimeUnix), SeriesID, TimeUnix) ensures:
//   - Time-range-only queries hit the primary index prefix
//   - SeriesID + time queries use partition pruning + both key columns
//
// PARTITION BY toStartOfMonth for bounded partition count (12/year).
const createGaugeTableSQL = `
CREATE TABLE IF NOT EXISTS otel_metrics_gauge (
    SeriesID UInt128 CODEC(ZSTD(1)),
    StartTimeUnix DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    TimeUnix DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    Value Float64 CODEC(ZSTD(1)),
    Flags UInt32 CODEC(ZSTD(1)),
    Attributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),

    INDEX idx_attr_key   mapKeys(Attributes)   TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE MergeTree()
PARTITION BY toStartOfMonth(TimeUnix)
ORDER BY (toStartOfHour(TimeUnix), SeriesID, toUnixTimestamp64Nano(TimeUnix))
SETTINGS index_granularity = 8192;
`

// otel_metrics_gauge_1m stores per-minute rollups of gauge samples (sum + count for avg at query time).
// Filled by otel_metrics_gauge_1m_mv on inserts into otel_metrics_gauge.
const createGauge1mRollupTableSQL = `
CREATE TABLE IF NOT EXISTS otel_metrics_gauge_1m (
    bucket DateTime CODEC(Delta(4), ZSTD(1)),
    SeriesID UInt128 CODEC(ZSTD(1)),
    ValueSum Float64 CODEC(ZSTD(1)),
    ValueCount UInt64 CODEC(Delta(8), ZSTD(1))
) ENGINE SummingMergeTree()
PARTITION BY toStartOfMonth(bucket)
ORDER BY (toStartOfHour(bucket), SeriesID, bucket)
SETTINGS index_granularity = 8192;
`

const createGauge1mRollupMVSQL = `
CREATE MATERIALIZED VIEW IF NOT EXISTS otel_metrics_gauge_1m_mv TO otel_metrics_gauge_1m AS
SELECT
    toStartOfMinute(TimeUnix) AS bucket,
    SeriesID,
    sum(Value) AS ValueSum,
    count() AS ValueCount
FROM otel_metrics_gauge
GROUP BY
    bucket,
    SeriesID;
`

const createSumTableSQL = `
CREATE TABLE IF NOT EXISTS otel_metrics_sum (
    SeriesID UInt128 CODEC(ZSTD(1)),
    StartTimeUnix DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    TimeUnix DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    Value Float64 CODEC(ZSTD(1)),
    Flags UInt32 CODEC(ZSTD(1)),
    Attributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),

    INDEX idx_attr_key   mapKeys(Attributes)   TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE MergeTree()
PARTITION BY toStartOfMonth(TimeUnix)
ORDER BY (toStartOfHour(TimeUnix), SeriesID, toUnixTimestamp64Nano(TimeUnix))
SETTINGS index_granularity = 8192;
`

const createHistogramTableSQL = `
CREATE TABLE IF NOT EXISTS otel_metrics_histogram (
    SeriesID UInt128 CODEC(ZSTD(1)),
    StartTimeUnix DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    TimeUnix DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    Count UInt64 CODEC(Delta(8), ZSTD(1)),
    Sum Float64 CODEC(ZSTD(1)),
    BucketCounts Array(UInt64) CODEC(ZSTD(1)),
    ExplicitBounds Array(Float64) CODEC(ZSTD(1)),
    Min Float64 CODEC(ZSTD(1)),
    Max Float64 CODEC(ZSTD(1)),
    Flags UInt32 CODEC(ZSTD(1)),
    Attributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),

    INDEX idx_attr_key   mapKeys(Attributes)   TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE MergeTree()
PARTITION BY toStartOfMonth(TimeUnix)
ORDER BY (toStartOfHour(TimeUnix), SeriesID, toUnixTimestamp64Nano(TimeUnix))
SETTINGS index_granularity = 8192;
`

const createExponentialHistogramTableSQL = `
CREATE TABLE IF NOT EXISTS otel_metrics_exponential_histogram (
    SeriesID UInt128 CODEC(ZSTD(1)),
    StartTimeUnix DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    TimeUnix DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    Count UInt64 CODEC(Delta(8), ZSTD(1)),
    Sum Float64 CODEC(ZSTD(1)),
    Scale Int32 CODEC(ZSTD(1)),
    ZeroCount UInt64 CODEC(ZSTD(1)),
    PositiveOffset Int32 CODEC(ZSTD(1)),
    PositiveBucketCounts Array(UInt64) CODEC(ZSTD(1)),
    NegativeOffset Int32 CODEC(ZSTD(1)),
    NegativeBucketCounts Array(UInt64) CODEC(ZSTD(1)),
    Min Float64 CODEC(ZSTD(1)),
    Max Float64 CODEC(ZSTD(1)),
    Flags UInt32 CODEC(ZSTD(1)),
    Attributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),

    INDEX idx_attr_key   mapKeys(Attributes)   TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE MergeTree()
PARTITION BY toStartOfMonth(TimeUnix)
ORDER BY (toStartOfHour(TimeUnix), SeriesID, toUnixTimestamp64Nano(TimeUnix))
SETTINGS index_granularity = 8192;
`

const createSummaryTableSQL = `
CREATE TABLE IF NOT EXISTS otel_metrics_summary (
    SeriesID UInt128 CODEC(ZSTD(1)),
    StartTimeUnix DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    TimeUnix DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    Count UInt64 CODEC(Delta(8), ZSTD(1)),
    Sum Float64 CODEC(ZSTD(1)),
    ValueAtQuantiles Nested(
        Quantile Float64,
        Value Float64
    ) CODEC(ZSTD(1)),
    Flags UInt32 CODEC(ZSTD(1)),
    Attributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),

    INDEX idx_attr_key   mapKeys(Attributes)   TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE MergeTree()
PARTITION BY toStartOfMonth(TimeUnix)
ORDER BY (toStartOfHour(TimeUnix), SeriesID, toUnixTimestamp64Nano(TimeUnix))
SETTINGS index_granularity = 8192;
`
