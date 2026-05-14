package clickhouse

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/big"
	"time"

	chclient "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/alesr/khipu/internal/series"
	"github.com/alesr/khipu/internal/store"
)

// maxInsertBatchRows caps each INSERT to stay within ClickHouse's recommended 10k–100k rows/insert.
const maxInsertBatchRows = 100_000

type MetricsStore struct {
	conn     driver.Conn
	username string
	password string
}

func New(ctx context.Context, addr, database, username, password string) (*MetricsStore, error) {
	conn, err := chclient.Open(&chclient.Options{
		Addr: []string{addr},
		Auth: chclient.Auth{
			Database: database,
			Username: username,
			Password: password,
		},
		Settings: chclient.Settings{
			"max_execution_time": 60,
			// coalesces many small per-RPC inserts into larger MergeTree parts server-side
			"async_insert": 1,
			// block until flushed to disk, OTLP export must only succeed after data is durable
			"wait_for_async_insert":        1,
			"async_insert_busy_timeout_ms": 200,      // flush after 200ms idle
			"async_insert_max_data_size":   10485760, // or when buffer hits 10 MiB
		},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("opening clickhouse connection: %w", err)
	}

	if err := conn.Ping(ctx); err != nil {
		if err := conn.Close(); err != nil {
			return nil, fmt.Errorf("closing clickhouse connection: %w", err)
		}
		return nil, fmt.Errorf("pinging clickhouse: %w", err)
	}
	return &MetricsStore{conn: conn, username: username, password: password}, nil
}

// Conn exposes the connection for integration tests that query state directly.
func (s *MetricsStore) Conn() driver.Conn {
	return s.conn
}

func (s *MetricsStore) CreateTables(ctx context.Context) error {
	ddls := []string{
		createMetricSeriesTableSQL,
		fmt.Sprintf(createMetricSeriesDictSQL, escapeSQL(s.username), escapeSQL(s.password)), // after the table it depends on
		createGaugeTableSQL,
		createGauge1mRollupTableSQL,
		createGauge1mRollupMVSQL,
		createSumTableSQL,
		createHistogramTableSQL,
		createExponentialHistogramTableSQL,
		createSummaryTableSQL,
	}

	for i, ddl := range ddls {
		if err := s.conn.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("could not initialize schema at step %d: %w", i, err)
		}
	}
	return nil
}

func (s *MetricsStore) InsertSeries(ctx context.Context, rows []store.SeriesRow) error {
	if len(rows) == 0 {
		return nil
	}

	for start := 0; start < len(rows); start += maxInsertBatchRows {
		end := min(start+maxInsertBatchRows, len(rows))
		chunk := rows[start:end]

		if err := func() error {
			batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO metric_series")
			if err != nil {
				return fmt.Errorf("error preparing series batch: %w", err)
			}
			defer batch.Close()

			for _, r := range chunk {
				if err := batch.Append(
					idToBigInt(r.SeriesID),
					r.ResourceAttributes,
					r.ResourceSchemaUrl,
					r.ScopeName,
					r.ScopeVersion,
					r.ScopeAttributes,
					r.ScopeDroppedAttrCount,
					r.ScopeSchemaUrl,
					r.ServiceName,
					r.MetricName,
					r.MetricDescription,
					r.MetricUnit,
					r.AggregationTemporality,
					r.IsMonotonic,
					r.Attributes,
					r.LastSeenAt,
				); err != nil {
					return fmt.Errorf("error appending series row: %w", err)
				}
			}
			if err := batch.Send(); err != nil {
				return fmt.Errorf("error sending series batch: %w", err)
			}
			return nil
		}(); err != nil {
			return err
		}
	}
	return nil
}

func (s *MetricsStore) InsertGauge(ctx context.Context, rows []store.GaugeRow) error {
	if len(rows) == 0 {
		return nil
	}

	for start := 0; start < len(rows); start += maxInsertBatchRows {
		end := min(start+maxInsertBatchRows, len(rows))
		chunk := rows[start:end]

		if err := func() error {
			batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO otel_metrics_gauge")
			if err != nil {
				return fmt.Errorf("preparing gauge batch: %w", err)
			}
			defer batch.Close()

			for _, r := range chunk {
				if err := batch.Append(
					idToBigInt(r.SeriesID),
					r.StartTimeUnix,
					r.TimeUnix,
					r.Value,
					r.Flags,
					r.Attributes,
				); err != nil {
					return fmt.Errorf("appending gauge row: %w", err)
				}
			}
			if err := batch.Send(); err != nil {
				return fmt.Errorf("sending gauge batch: %w", err)
			}
			return nil
		}(); err != nil {
			return err
		}
	}
	return nil
}

func (s *MetricsStore) InsertSum(ctx context.Context, rows []store.SumRow) error {
	if len(rows) == 0 {
		return nil
	}

	for start := 0; start < len(rows); start += maxInsertBatchRows {
		end := min(start+maxInsertBatchRows, len(rows))
		chunk := rows[start:end]

		if err := func() error {
			batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO otel_metrics_sum")
			if err != nil {
				return fmt.Errorf("preparing sum batch: %w", err)
			}
			defer batch.Close()

			for _, r := range chunk {
				if err := batch.Append(
					idToBigInt(r.SeriesID),
					r.StartTimeUnix,
					r.TimeUnix,
					r.Value,
					r.Flags,
					r.Attributes,
				); err != nil {
					return fmt.Errorf("appending sum row: %w", err)
				}
			}
			if err := batch.Send(); err != nil {
				return fmt.Errorf("sending sum batch: %w", err)
			}
			return nil
		}(); err != nil {
			return err
		}
	}
	return nil
}

func (s *MetricsStore) Close() error {
	return s.conn.Close()
}

func escapeSQL(s string) string {
	result := make([]byte, 0, len(s))
	for i := range len(s) {
		if s[i] == '\'' {
			result = append(result, '\'', '\'')
		} else {
			result = append(result, s[i])
		}
	}
	return string(result)
}

// idToBigInt converts a series.ID (city.U128) to *big.Int for clickhouse-go UInt128 columns.
func idToBigInt(id series.ID) *big.Int {
	var buf [16]byte
	binary.BigEndian.PutUint64(buf[0:8], id.High)
	binary.BigEndian.PutUint64(buf[8:16], id.Low)
	return new(big.Int).SetBytes(buf[:])
}
