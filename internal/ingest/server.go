package ingest

import (
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc"
)

func NewGRPCServer(handler colmetricspb.MetricsServiceServer, maxRecvMsgSize int) *grpc.Server {
	srv := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.MaxRecvMsgSize(maxRecvMsgSize),
	)
	colmetricspb.RegisterMetricsServiceServer(srv, handler)
	return srv
}
