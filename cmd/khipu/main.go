package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/alesr/khipu/internal/ingest"
	"github.com/alesr/khipu/internal/series"
	chstore "github.com/alesr/khipu/internal/store/clickhouse"
	"github.com/alesr/khipu/internal/telemetry"
	env "github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type config struct {
	ListenAddr          string `env:"LISTEN_ADDR"                envDefault:"localhost:4317"`
	ClickHouseAddr      string `env:"CLICKHOUSE_ADDR"            envDefault:"localhost:9000"`
	ClickHouseDatabase  string `env:"CLICKHOUSE_DATABASE"        envDefault:"default"`
	ClickHouseUser      string `env:"CLICKHOUSE_USER"            envDefault:"default"`
	ClickHousePassword  string `env:"CLICKHOUSE_PASSWORD"        envDefault:"dev"`
	SeriesCacheCapacity int    `env:"SERIES_CACHE_CAPACITY"      envDefault:"100000"`
	MaxRecvMsgSize      int    `env:"MAX_RECV_MSG_SIZE"          envDefault:"16777216"`
	Dash0Enabled        bool   `env:"DASH0_ENABLED"              envDefault:"false"`
	OTLPEndpoint        string `env:"OTEL_EXPORTER_OTLP_ENDPOINT"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() (err error) {
	if err := godotenv.Load(); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("could not load .env: %w", err)
	}

	var cfg config
	if err := env.Parse(&cfg); err != nil {
		return fmt.Errorf("could not parse config: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	otelShutdown, err := telemetry.Setup(ctx, telemetry.Config{
		Enabled:      cfg.Dash0Enabled,
		OTLPEndpoint: cfg.OTLPEndpoint,
		ServiceName:  "khipu",
	})
	if err != nil {
		return fmt.Errorf("could not setup telemetry: %w", err)
	}

	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = errors.Join(err, otelShutdown(shutdownCtx))
	}()

	logger := otelslog.NewLogger("khipu")

	logger.InfoContext(ctx, "Starting application")

	logger.InfoContext(ctx, "Connecting to ClickHouse", slog.String("addr", cfg.ClickHouseAddr))

	metricsStore, err := chstore.New(ctx, cfg.ClickHouseAddr, cfg.ClickHouseDatabase, cfg.ClickHouseUser, cfg.ClickHousePassword)
	if err != nil {
		return fmt.Errorf("could not connect to ClickHouse: %w", err)
	}

	defer func() {
		err = errors.Join(err, metricsStore.Close())
	}()

	if err := metricsStore.CreateTables(ctx); err != nil {
		return fmt.Errorf("could not create ClickHouse tables: %w", err)
	}

	logger.InfoContext(ctx, "ClickHouse tables ready")

	cache := series.NewCache(cfg.SeriesCacheCapacity)

	obs, err := ingest.NewObservability(otel.Meter("github.com/alesr/khipu"), otel.Tracer("github.com/alesr/khipu"))
	if err != nil {
		return fmt.Errorf("could not initialize ingest observability: %w", err)
	}

	handler := ingest.NewHandler(metricsStore, cache, logger, obs)
	grpcServer := ingest.NewGRPCServer(handler, cfg.MaxRecvMsgSize)

	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(grpcServer, healthServer)
	healthServer.SetServingStatus("otlp.metrics", healthpb.HealthCheckResponse_SERVING)

	logger.InfoContext(ctx, "Starting listener", slog.String("addr", cfg.ListenAddr))

	listener, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("could not listen on %s: %w", cfg.ListenAddr, err)
	}

	// graceful shutdown

	go func() {
		<-ctx.Done()
		logger.InfoContext(ctx, "Shutting down gracefully")
		healthServer.SetServingStatus("otlp.metrics", healthpb.HealthCheckResponse_NOT_SERVING)

		stopped := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(stopped)
		}()

		// give in-flight requests some time to drain cleanly, then force-stop
		t := time.NewTimer(10 * time.Second)
		defer t.Stop()

		select {
		case <-stopped:
			logger.InfoContext(ctx, "Graceful shutdown complete")
		case <-t.C:
			logger.WarnContext(ctx, "Graceful shutdown timed out, forcing stop")
			grpcServer.Stop()
		}
	}()

	logger.InfoContext(ctx, "gRPC server listening", slog.String("addr", cfg.ListenAddr))
	return grpcServer.Serve(listener)
}
