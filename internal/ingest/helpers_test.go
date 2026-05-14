package ingest

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/alesr/khipu/internal/series"
	chstore "github.com/alesr/khipu/internal/store/clickhouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.opentelemetry.io/otel"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	otelmetrics "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func setupTestServer(t *testing.T) (colmetricspb.MetricsServiceClient, func()) {
	t.Helper()

	maxRecvMsgSize := 16777216
	buffer := 1024 * 1024

	lis := bufconn.Listen(buffer)

	handler := NewHandler(newMetricsStoreMock(), nil, noopLogger(t), newTestObservability(t))

	grpcServer := NewGRPCServer(handler, maxRecvMsgSize)

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("error serving server: %v", err)
		}
	}()

	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(
			func(context.Context, string) (net.Conn, error) {
				return lis.Dial()
			},
		),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)

	require.NoError(t, err, "connecting test grpc client")

	closer := func() {
		if err := conn.Close(); err != nil {
			log.Printf("error closing client connection: %v", err)
		}

		if err := lis.Close(); err != nil {
			log.Printf("error closing listener: %v", err)
		}
		grpcServer.Stop()
	}
	return colmetricspb.NewMetricsServiceClient(conn), closer
}

func setupIntegration(t *testing.T) (*chstore.MetricsStore, colmetricspb.MetricsServiceClient, func()) {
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

	s, err := chstore.New(ctx, addr, "default", "default", "test")
	require.NoError(t, err, "creating clickhouse metrics store")

	require.NoError(t, s.CreateTables(ctx), "creating tables")

	cache := series.NewCache(1000)

	lis := bufconn.Listen(1024 * 1024)

	logger := noopLogger(t)

	obs, err := NewObservability(otel.Meter(instrumentationName+"/integration"), otel.Tracer(instrumentationName+"/integration"))
	require.NoError(t, err, "creating ingest observability")

	handler := NewHandler(s, cache, logger, obs)

	grpcServer := NewGRPCServer(handler, testMaxRecvMsgSize)

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("error serving server: %v", err)
		}
	}()

	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err, "connecting to grpc server")

	client := colmetricspb.NewMetricsServiceClient(conn)

	cleanup := func() {
		conn.Close()
		grpcServer.Stop()
		lis.Close()
		s.Close()
		if err := ctr.Terminate(ctx); err != nil {
			t.Logf("Failed whiled terminating clickhouse container: %v", err)
		}
	}
	return s, client, cleanup
}

func gaugeRequest(t *testing.T, svcName, metricName string, value float64) *colmetricspb.ExportMetricsServiceRequest {
	t.Helper()

	serviceAttr := &commonpb.KeyValue{
		Key: "service.name",
		Value: &commonpb.AnyValue{
			Value: &commonpb.AnyValue_StringValue{StringValue: svcName},
		},
	}

	point := &otelmetrics.NumberDataPoint{
		Value: &otelmetrics.NumberDataPoint_AsDouble{AsDouble: value},
	}

	metric := &otelmetrics.Metric{
		Name: metricName,
		Data: &otelmetrics.Metric_Gauge{
			Gauge: &otelmetrics.Gauge{
				DataPoints: []*otelmetrics.NumberDataPoint{point},
			},
		},
	}

	scopeMetrics := &otelmetrics.ScopeMetrics{
		Scope:   &commonpb.InstrumentationScope{Name: "scope"},
		Metrics: []*otelmetrics.Metric{metric},
	}

	resourceMetrics := &otelmetrics.ResourceMetrics{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{serviceAttr}},
		ScopeMetrics: []*otelmetrics.ScopeMetrics{
			scopeMetrics,
		},
	}

	return &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*otelmetrics.ResourceMetrics{resourceMetrics},
	}
}

func requireInternalStatus(t *testing.T, err error) {
	t.Helper()

	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok, "expected gRPC status error")
	assert.Equal(t, codes.Internal, st.Code())
}

func noopLogger(t *testing.T) *slog.Logger {
	t.Helper()
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestObservability(t *testing.T) Observability {
	t.Helper()

	obs, err := NewObservability(otel.Meter(instrumentationName+"/test"), otel.Tracer(instrumentationName+"/test"))
	require.NoError(t, err)

	return obs
}
