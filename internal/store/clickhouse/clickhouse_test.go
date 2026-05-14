package clickhouse

import (
	"context"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/alesr/khipu/internal/series"
	"github.com/alesr/khipu/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func setupClickHouse(t *testing.T) (*MetricsStore, func()) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in -short mode")
	}

	ctx := context.Background()

	ctr, err := testcontainers.Run(ctx, "clickhouse/clickhouse-server:26.2",
		testcontainers.WithExposedPorts("9000/tcp"),
		testcontainers.WithEnv(map[string]string{
			"CLICKHOUSE_USER":     "default",
			"CLICKHOUSE_PASSWORD": "test",
		}),
		testcontainers.WithWaitStrategy(
			wait.ForListeningPort("9000/tcp").WithStartupTimeout(60*time.Second),
		),
	)
	require.NoError(t, err, "starting clickhouse container")

	host, err := ctr.Host(ctx)
	require.NoError(t, err, "getting container host")

	mappedPort, err := ctr.MappedPort(ctx, "9000/tcp")
	require.NoError(t, err, "getting mapped port")

	addr := fmt.Sprintf("%s:%s", host, mappedPort.Port())
	s, err := New(ctx, addr, "default", "default", "test")
	require.NoError(t, err, "creating clickhouse metrics store")

	cleanup := func() {
		s.Close()
		if err := ctr.Terminate(ctx); err != nil {
			t.Logf("terminating clickhouse container: %v", err)
		}
	}
	return s, cleanup
}

func TestClickHouse_CreateTables(t *testing.T) {
	s, cleanup := setupClickHouse(t)
	defer cleanup()

	ctx := context.Background()
	require.NoError(t, s.CreateTables(ctx))

	expectedTables := []string{
		"metric_series",
		"otel_metrics_gauge",
		"otel_metrics_gauge_1m",
		"otel_metrics_sum",
		"otel_metrics_histogram",
		"otel_metrics_exponential_histogram",
		"otel_metrics_summary",
	}

	for _, table := range expectedTables {
		var count uint64
		err := s.conn.QueryRow(ctx,
			"SELECT count() FROM system.tables WHERE database = 'default' AND name = $1", table,
		).Scan(&count)
		require.NoError(t, err, "querying system.tables for %s", table)
		assert.Equal(t, uint64(1), count, "table %s must exist", table)
	}

	var dictCount uint64
	err := s.conn.QueryRow(ctx,
		"SELECT count() FROM system.dictionaries WHERE database = 'default' AND name = 'metric_series_dict'",
	).Scan(&dictCount)
	require.NoError(t, err, "querying system.dictionaries")
	assert.Equal(t, uint64(1), dictCount, "metric_series_dict must exist")

	var mvCount uint64
	err = s.conn.QueryRow(ctx,
		"SELECT count() FROM system.tables WHERE database = 'default' AND name = 'otel_metrics_gauge_1m_mv'",
	).Scan(&mvCount)
	require.NoError(t, err, "querying system.tables for MV")
	assert.Equal(t, uint64(1), mvCount, "otel_metrics_gauge_1m_mv must exist")
}

func TestClickHouse_InsertSeriesAndGauge(t *testing.T) {
	s, cleanup := setupClickHouse(t)
	defer cleanup()

	ctx := context.Background()
	require.NoError(t, s.CreateTables(ctx))

	now := time.Now()
	startTime := now.Add(-time.Minute)

	sid := series.ComputeID(
		map[string]string{"service.name": "test-service", "host.name": "test-host"},
		"test-scope", "1.0.0", "cpu.utilization",
		map[string]string{"cpu": "0"},
	)

	require.NoError(t, s.InsertSeries(ctx, []store.SeriesRow{
		{
			SeriesID:           sid,
			ResourceAttributes: map[string]string{"service.name": "test-service", "host.name": "test-host"},
			ResourceSchemaUrl:  "https://opentelemetry.io/schemas/1.4.0",
			ScopeName:          "test-scope",
			ScopeVersion:       "1.0.0",
			ScopeAttributes:    map[string]string{},
			ServiceName:        "test-service",
			MetricName:         "cpu.utilization",
			MetricDescription:  "CPU utilization percentage",
			MetricUnit:         "%",
			Attributes:         map[string]string{"cpu": "0"},
			LastSeenAt:         now,
		},
	}))

	require.NoError(t, s.InsertGauge(ctx, []store.GaugeRow{
		{
			SeriesID:      sid,
			StartTimeUnix: startTime,
			TimeUnix:      now,
			Value:         42.5,
			Flags:         0,
			Attributes:    map[string]string{"cpu": "0"},
		},
	}))

	var (
		gotSeriesID *big.Int
		svcName     string
		metricName  string
	)
	err := s.conn.QueryRow(ctx,
		"SELECT SeriesID, ServiceName, MetricName FROM metric_series FINAL WHERE MetricName = 'cpu.utilization'",
	).Scan(&gotSeriesID, &svcName, &metricName)
	require.NoError(t, err, "querying metric_series")
	assert.Equal(t, "test-service", svcName)
	assert.Equal(t, "cpu.utilization", metricName)

	var (
		gaugeSeriesID *big.Int
		value         float64
	)
	err = s.conn.QueryRow(ctx, "SELECT SeriesID, Value FROM otel_metrics_gauge").Scan(&gaugeSeriesID, &value)
	require.NoError(t, err, "querying gauge")
	assert.Equal(t, 42.5, value)
	assert.Equal(t, 0, gotSeriesID.Cmp(gaugeSeriesID), "gauge SeriesID must match series table SeriesID")

	// inline attributes must be stored on the datapoint row and filterable without a JOIN
	// this is the key justification for why Attributes lives on both metric_series and the fact tables
	var attrValue float64
	err = s.conn.QueryRow(ctx,
		"SELECT Value FROM otel_metrics_gauge WHERE Attributes['cpu'] = '0'",
	).Scan(&attrValue)
	require.NoError(t, err, "querying gauge by inline attribute")
	assert.Equal(t, 42.5, attrValue)

	var (
		rollupSum   float64
		rollupCount uint64
	)

	err = s.conn.QueryRow(ctx, `
		SELECT ValueSum, ValueCount
		FROM otel_metrics_gauge_1m
		WHERE SeriesID = (SELECT SeriesID FROM otel_metrics_gauge LIMIT 1)
	`).Scan(&rollupSum, &rollupCount)
	require.NoError(t, err, "querying gauge 1m rollup")
	assert.Equal(t, 42.5, rollupSum)
	assert.Equal(t, uint64(1), rollupCount)
}

func TestClickHouse_InsertSeriesAndSum(t *testing.T) {
	s, cleanup := setupClickHouse(t)
	defer cleanup()

	ctx := context.Background()
	require.NoError(t, s.CreateTables(ctx))

	now := time.Now()
	startTime := now.Add(-time.Minute)

	sid := series.ComputeID(
		map[string]string{"service.name": "test-service"},
		"test-scope", "1.0.0", "http.requests.total",
		map[string]string{"method": "GET", "status": "200"},
	)

	require.NoError(t, s.InsertSeries(ctx, []store.SeriesRow{
		{
			SeriesID:               sid,
			ResourceAttributes:     map[string]string{"service.name": "test-service"},
			ScopeName:              "test-scope",
			ScopeVersion:           "1.0.0",
			ScopeAttributes:        map[string]string{},
			ServiceName:            "test-service",
			MetricName:             "http.requests.total",
			MetricUnit:             "{request}",
			AggregationTemporality: 2,
			IsMonotonic:            true,
			Attributes:             map[string]string{"method": "GET", "status": "200"},
			LastSeenAt:             now,
		},
	}))

	require.NoError(t, s.InsertSum(ctx, []store.SumRow{
		{
			GaugeRow: store.GaugeRow{
				SeriesID:      sid,
				StartTimeUnix: startTime,
				TimeUnix:      now,
				Value:         1234,
				Flags:         0,
			},
		},
	}))

	var value float64
	err := s.conn.QueryRow(ctx,
		"SELECT Value FROM otel_metrics_sum",
	).Scan(&value)
	require.NoError(t, err, "querying sum")
	assert.Equal(t, float64(1234), value)

	// AggregationTemporality and IsMonotonic are per-series, stored in metric_series
	var (
		aggregationTemporality int32
		isMonotonic            bool
	)

	err = s.conn.QueryRow(ctx,
		"SELECT AggregationTemporality, IsMonotonic FROM metric_series WHERE MetricName = 'http.requests.total'",
	).Scan(&aggregationTemporality, &isMonotonic)
	require.NoError(t, err, "querying series metadata")
	assert.Equal(t, int32(2), aggregationTemporality)
	assert.True(t, isMonotonic)
}

func TestClickHouse_SeriesDeduplication(t *testing.T) {
	s, cleanup := setupClickHouse(t)
	defer cleanup()

	ctx := context.Background()
	require.NoError(t, s.CreateTables(ctx))

	sid := series.ComputeID(
		map[string]string{"service.name": "svc"},
		"scope", "1.0", "metric",
		nil,
	)

	// insert same series twice with different LastSeenAt
	t1 := time.Now().Add(-time.Minute)
	t2 := time.Now()

	for _, ts := range []time.Time{t1, t2} {
		require.NoError(t, s.InsertSeries(ctx, []store.SeriesRow{{
			SeriesID:           sid,
			ResourceAttributes: map[string]string{"service.name": "svc"},
			ScopeName:          "scope",
			ScopeVersion:       "1.0",
			ServiceName:        "svc",
			MetricName:         "metric",
			ScopeAttributes:    map[string]string{},
			Attributes:         map[string]string{},
			LastSeenAt:         ts,
		}}))
	}

	// force merge to trigger ReplacingMergeTree dedup
	require.NoError(t, s.conn.Exec(ctx, "OPTIMIZE TABLE metric_series FINAL"))

	var count uint64
	err := s.conn.QueryRow(ctx, "SELECT count() FROM metric_series FINAL").Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), count, "ReplacingMergeTree must deduplicate to a single row")
}

func TestClickHouse_DictionaryLookup(t *testing.T) {
	s, cleanup := setupClickHouse(t)
	defer cleanup()

	ctx := context.Background()
	require.NoError(t, s.CreateTables(ctx))

	now := time.Now()
	sid := series.ComputeID(
		map[string]string{"service.name": "dict-svc"},
		"scope", "1.0", "dict.metric",
		nil,
	)

	require.NoError(t, s.InsertSeries(ctx, []store.SeriesRow{{
		SeriesID:           sid,
		ResourceAttributes: map[string]string{"service.name": "dict-svc"},
		ScopeName:          "scope",
		ScopeVersion:       "1.0",
		ServiceName:        "dict-svc",
		MetricName:         "dict.metric",
		ScopeAttributes:    map[string]string{},
		Attributes:         map[string]string{},
		LastSeenAt:         now,
	}}))

	require.NoError(t, s.InsertGauge(ctx, []store.GaugeRow{{
		SeriesID:      sid,
		StartTimeUnix: now.Add(-time.Minute),
		TimeUnix:      now,
		Value:         77.7,
	}}))

	// reload dictionary to pick up new data
	require.NoError(t, s.conn.Exec(ctx, "SYSTEM RELOAD DICTIONARY metric_series_dict"))

	var (
		svcName    string
		metricName string
		value      float64
	)

	err := s.conn.QueryRow(ctx, `
		SELECT
			dictGet('metric_series_dict', 'ServiceName', g.SeriesID) AS ServiceName,
			dictGet('metric_series_dict', 'MetricName', g.SeriesID) AS MetricName,
			g.Value
		FROM otel_metrics_gauge g
	`).Scan(&svcName, &metricName, &value)
	require.NoError(t, err, "querying with dictGet")
	assert.Equal(t, "dict-svc", svcName)
	assert.Equal(t, "dict.metric", metricName)
	assert.Equal(t, 77.7, value)
}
