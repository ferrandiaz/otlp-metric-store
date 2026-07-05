package ingest

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ferran/otlp-metric-store/internal/storage"
)

const instrumentationName = "github.com/ferran/otlp-metric-store/internal/ingest"

// Service implements the OTLP MetricsService gRPC endpoint, mapping incoming
// metrics into metadata + point rows and writing them to the store.
type Service struct {
	store           storage.MetricsStore
	timestampLeeway time.Duration

	requestsReceivedCounter  metric.Int64Counter
	datapointsDroppedCounter metric.Int64Counter
	insertFailuresCounter    metric.Int64Counter

	colmetricspb.UnimplementedMetricsServiceServer
}

// NewService creates the gRPC metrics service backed by the given store.
// Data points whose timestamp deviates more than timestampLeeway from the
// server clock are rejected; <= 0 disables the check.
func NewService(store storage.MetricsStore, timestampLeeway time.Duration) (*Service, error) {
	meter := otel.Meter(instrumentationName)
	received, err := meter.Int64Counter("otlp_metric_store.requests.received",
		metric.WithDescription("The number of OTLP export requests received"),
		metric.WithUnit("{request}"))
	if err != nil {
		return nil, err
	}
	dropped, err := meter.Int64Counter("otlp_metric_store.datapoints.dropped",
		metric.WithDescription("The number of data points rejected during ingestion, by reason"),
		metric.WithUnit("{datapoint}"))
	if err != nil {
		return nil, err
	}
	insertFailures, err := meter.Int64Counter("otlp_metric_store.insert.failures",
		metric.WithDescription("The number of failed storage writes"),
		metric.WithUnit("{failure}"))
	if err != nil {
		return nil, err
	}
	return &Service{
		store:                    store,
		timestampLeeway:          timestampLeeway,
		requestsReceivedCounter:  received,
		datapointsDroppedCounter: dropped,
		insertFailuresCounter:    insertFailures,
	}, nil
}

// Export handles one OTLP ExportMetricsServiceRequest. Data points that
// cannot be stored (unsupported type, timestamp too far from the server
// clock) are reported through the response's PartialSuccess rather than
// failing the request.
func (s *Service) Export(ctx context.Context, request *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	s.requestsReceivedCounter.Add(ctx, 1)

	batch := mapResourceMetrics(request.GetResourceMetrics(), s.timestampLeeway)

	// Unavailable so well-behaved OTLP clients retry instead of dropping
	// the batch.
	if err := s.store.InsertBatch(ctx, batch.WriteBatch()); err != nil {
		s.insertFailuresCounter.Add(ctx, 1)
		slog.ErrorContext(ctx, "Failed to store metrics", slog.String("error", err.Error()))
		return nil, status.Errorf(codes.Unavailable, "storing metrics: %v", err)
	}

	resp := &colmetricspb.ExportMetricsServiceResponse{}
	if rejected := batch.Rejected.Total(); rejected > 0 {
		s.recordDropped(ctx, batch.Rejected)
		slog.WarnContext(ctx, "Rejected data points",
			slog.Int64("count", rejected),
			slog.String("detail", batch.Rejected.Message()))
		resp.PartialSuccess = &colmetricspb.ExportMetricsPartialSuccess{
			RejectedDataPoints: rejected,
			ErrorMessage:       batch.Rejected.Message(),
		}
	}
	return resp, nil
}

func (s *Service) recordDropped(ctx context.Context, r RejectionStats) {
	if r.OutsideTimeWindow > 0 {
		s.datapointsDroppedCounter.Add(ctx, r.OutsideTimeWindow,
			metric.WithAttributes(attribute.String("reason", "outside_time_window")))
	}
	if r.InvalidTimestamp > 0 {
		s.datapointsDroppedCounter.Add(ctx, r.InvalidTimestamp,
			metric.WithAttributes(attribute.String("reason", "invalid_timestamp")))
	}
	if r.NoRecordedValue > 0 {
		s.datapointsDroppedCounter.Add(ctx, r.NoRecordedValue,
			metric.WithAttributes(attribute.String("reason", "no_recorded_value")))
	}
	if r.UnsafeInteger > 0 {
		s.datapointsDroppedCounter.Add(ctx, r.UnsafeInteger,
			metric.WithAttributes(attribute.String("reason", "unsafe_integer")))
	}
	for metricType, n := range r.UnsupportedType {
		s.datapointsDroppedCounter.Add(ctx, n,
			metric.WithAttributes(
				attribute.String("reason", "unsupported_type"),
				attribute.String("metric_type", metricType)))
	}
}
