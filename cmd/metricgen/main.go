// metricgen sends synthetic OTLP gauge and sum metrics to the ingest endpoint on a fixed interval.
// Run alongside the server to generate traffic for local development or testing.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/alesr/khipu/internal/telemetry"
	env "github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const otelSchemaURL = "https://opentelemetry.io/schemas/1.27.0"

var (
	serviceNames = []string{"frontend", "backend", "worker", "cache", "db", "api-gateway"}
	hostNames    = []string{"host-01", "host-02", "host-03", "host-04"}
	httpMethods  = []string{"GET", "POST", "PUT", "DELETE"}
	httpStatuses = []string{"200", "201", "400", "404", "500"}
	errorTypes   = []string{"timeout", "connection_refused", "internal", "bad_gateway"}
)

type config struct {
	Endpoint     string        `env:"LISTEN_ADDR"                 envDefault:"localhost:4317"`
	Interval     time.Duration `env:"GEN_INTERVAL"                envDefault:"1s"`
	Services     int           `env:"GEN_SERVICES"                envDefault:"3"`
	Dash0Enabled bool          `env:"DASH0_ENABLED"               envDefault:"false"`
	OTLPEndpoint string        `env:"OTEL_EXPORTER_OTLP_ENDPOINT"`
}

func main() {
	if err := godotenv.Load(); err != nil && !os.IsNotExist(err) {
		log.Fatalf("Failed to load .env: %v", err)
	}

	var cfg config
	if err := env.Parse(&cfg); err != nil {
		log.Fatalf("Failed to parse config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	otelShutdown, err := telemetry.Setup(ctx, telemetry.Config{
		Enabled:      cfg.Dash0Enabled,
		OTLPEndpoint: cfg.OTLPEndpoint,
		ServiceName:  "khipu-metricgen",
	})
	if err != nil {
		log.Fatalf("Failed to set up telemetry: %v", err)
	}

	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := otelShutdown(shutdownCtx); err != nil {
			log.Printf("Failed to shut down telemetry: %v", err)
		}
	}()

	logger := otelslog.NewLogger("khipu-metricgen")

	meter := otel.Meter("github.com/alesr/khipu/metricgen")
	tracer := otel.Tracer("github.com/alesr/khipu/metricgen")

	exportsTotal, err := meter.Int64Counter(
		"khipu.metricgen.exports.total",
		metric.WithDescription("Total successful export calls"),
		metric.WithUnit("{export}"),
	)
	if err != nil {
		log.Fatalf("Failed to create exports counter: %v", err)
	}

	exportErrors, err := meter.Int64Counter(
		"khipu.metricgen.export.errors",
		metric.WithDescription("Failed export calls"),
		metric.WithUnit("{error}"),
	)
	if err != nil {
		log.Fatalf("Failed to create export errors counter: %v", err)
	}

	conn, err := grpc.NewClient(cfg.Endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect to %s: %v", cfg.Endpoint, err)
	}
	defer conn.Close()

	client := colmetricspb.NewMetricsServiceClient(conn)

	logger.InfoContext(
		ctx,
		"metricgen started",
		"endpoint", cfg.Endpoint,
		"interval", cfg.Interval.String(),
		"services", cfg.Services,
	)

	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()

	var exported int

	for {
		select {
		case <-ctx.Done():
			logger.InfoContext(ctx, "metricgen stopping", "exports", exported)
			return

		case <-ticker.C:
			exportCtx, span := tracer.Start(ctx, "metricgen.export")
			req := buildRequest(cfg.Services)

			_, exportErr := client.Export(exportCtx, req)
			if exportErr != nil {
				span.RecordError(exportErr)
				exportErrors.Add(exportCtx, 1)
				logger.ErrorContext(exportCtx, "Export failed", "error", exportErr.Error())
				span.End()
				continue
			}

			span.End()
			exported++
			exportsTotal.Add(exportCtx, 1)

			logger.DebugContext(exportCtx, "Export sent", "n", exported, "resource_metrics", len(req.ResourceMetrics))
		}
	}
}
