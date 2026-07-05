// Command server runs the OTLP metric store: a gRPC endpoint receiving OTLP
// metrics and persisting them into ClickHouse as a hash-keyed metadata
// lookup table plus per-type value tables.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/ferran/otlp-metric-store/internal/ingest"
	"github.com/ferran/otlp-metric-store/internal/otelsetup"
	"github.com/ferran/otlp-metric-store/internal/storage"
)

const name = "github.com/ferran/otlp-metric-store"

var (
	listenAddr            = flag.String("listenAddr", envOr("LISTEN_ADDR", "0.0.0.0:4317"), "The gRPC listen address")
	maxReceiveMessageSize = flag.Int("maxReceiveMessageSize", 16777216, "The max message size in bytes the server can receive")
	clickhouseAddr        = flag.String("clickhouseAddr", envOr("CLICKHOUSE_ADDR", "localhost:9000"), "ClickHouse native protocol address")
	clickhouseDatabase    = flag.String("clickhouseDatabase", envOr("CLICKHOUSE_DATABASE", "default"), "ClickHouse database")
	clickhouseUser        = flag.String("clickhouseUser", envOr("CLICKHOUSE_USER", "default"), "ClickHouse user")
	clickhousePassword    = flag.String("clickhousePassword", envOr("CLICKHOUSE_PASSWORD", ""), "ClickHouse password")
	timestampLeeway       = flag.Duration("timestampLeeway", 0, "Reject data points whose timestamp deviates more than this from server time (0 disables)")
	maxInflightRequests   = flag.Int("maxInflightRequests", 256, "The maximum concurrent unary export requests across the server")
	shutdownTimeout       = flag.Duration("shutdownTimeout", 30*time.Second, "Maximum time to wait for graceful gRPC shutdown before forcing stop")
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	if err := run(); err != nil {
		log.Fatalln(err)
	}
}

func run() (err error) {
	flag.Parse()

	logger := otelslog.NewLogger(name)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Set up OpenTelemetry.
	otelShutdown, err := otelsetup.SetupOTelSDK(ctx)
	if err != nil {
		return err
	}
	// Handle shutdown properly so nothing leaks.
	defer func() {
		err = errors.Join(err, otelShutdown(context.Background()))
	}()
	slog.Info("Starting otlp-metric-store")

	store, err := connectClickHouse(ctx)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, store.Close())
	}()

	if err := store.CreateTables(ctx); err != nil {
		return fmt.Errorf("creating tables: %w", err)
	}

	svc, err := ingest.NewService(store, *timestampLeeway)
	if err != nil {
		return fmt.Errorf("creating metrics service: %w", err)
	}

	slog.Info("Starting listener", slog.String("listenAddr", *listenAddr))
	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		return err
	}

	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.MaxRecvMsgSize(*maxReceiveMessageSize),
		grpc.UnaryInterceptor(limitUnaryConcurrency(*maxInflightRequests)),
		grpc.Creds(insecure.NewCredentials()),
	)
	colmetricspb.RegisterMetricsServiceServer(grpcServer, svc)

	go func() {
		<-ctx.Done()
		stop()
		slog.Info("Shutting down gRPC server")
		gracefulStopWithDeadline(grpcServer, *shutdownTimeout)
	}()

	slog.Info("Starting gRPC server")
	if err := grpcServer.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

func gracefulStopWithDeadline(server *grpc.Server, timeout time.Duration) {
	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-stopped:
	case <-timer.C:
		slog.Warn("Graceful shutdown deadline exceeded, forcing gRPC stop",
			slog.Duration("timeout", timeout))
		server.Stop()
		<-stopped
	}
}

func limitUnaryConcurrency(max int) grpc.UnaryServerInterceptor {
	if max <= 0 {
		return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			return handler(ctx, req)
		}
	}
	sem := make(chan struct{}, max)
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
			return handler(ctx, req)
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		default:
			return nil, status.Error(codes.ResourceExhausted, "too many concurrent export requests")
		}
	}
}

// connectClickHouse retries the initial connection so the server tolerates
// ClickHouse still warming up (e.g. right after docker compose up).
func connectClickHouse(ctx context.Context) (*storage.ClickHouseMetricsStore, error) {
	const (
		attempts = 10
		backoff  = 2 * time.Second
	)
	var lastErr error
	for i := 1; i <= attempts; i++ {
		store, err := storage.NewClickHouseMetricsStore(ctx, *clickhouseAddr, *clickhouseDatabase, *clickhouseUser, *clickhousePassword)
		if err == nil {
			return store, nil
		}
		lastErr = err
		slog.Warn("ClickHouse not ready, retrying",
			slog.String("addr", *clickhouseAddr),
			slog.Int("attempt", i),
			slog.String("error", err.Error()))
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
	}
	return nil, fmt.Errorf("connecting to clickhouse after %d attempts: %w", attempts, lastErr)
}
