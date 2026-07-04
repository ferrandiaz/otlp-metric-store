package ingest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.opentelemetry.io/otel"

	"github.com/ferran/otlp-metric-store/internal/storage"
)

func exportRequest(metrics ...*metricspb.Metric) *colmetricspb.ExportMetricsServiceRequest {
	return &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: testResourceMetrics(metrics),
	}
}

func gaugeMetric(name string, dps ...*metricspb.NumberDataPoint) *metricspb.Metric {
	return &metricspb.Metric{
		Name: name,
		Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: dps}},
	}
}

func histogramMetric(name string, timeNano uint64) *metricspb.Metric {
	return &metricspb.Metric{
		Name: name,
		Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			DataPoints: []*metricspb.HistogramDataPoint{{TimeUnixNano: timeNano}},
		}},
	}
}

func TestExport_RejectsPointsOutsideTimestampLeeway(t *testing.T) {
	store := &fakeStore{}
	svc, err := NewService(store, 10*time.Minute)
	if err != nil {
		t.Fatalf("creating service: %v", err)
	}

	now := time.Now()
	fresh := gaugePoint(nil, uint64(now.UnixNano()), 1.0)
	stale := gaugePoint(nil, uint64(now.Add(-time.Hour).UnixNano()), 2.0)
	future := gaugePoint(nil, uint64(now.Add(time.Hour).UnixNano()), 3.0)

	resp, err := svc.Export(context.Background(), exportRequest(gaugeMetric("g", fresh, stale, future)))
	if err != nil {
		t.Fatalf("export: %v", err)
	}

	if got := resp.GetPartialSuccess().GetRejectedDataPoints(); got != 2 {
		t.Errorf("expected PartialSuccess.RejectedDataPoints=2 (stale + future), got %d", got)
	}
	if len(store.gaugePoints) != 1 {
		t.Fatalf("expected only the fresh point to be stored, got %d points", len(store.gaugePoints))
	}
	if store.gaugePoints[0].Value != 1.0 {
		t.Errorf("expected the fresh point (Value=1.0) to be stored, got Value=%f", store.gaugePoints[0].Value)
	}
}

func TestExport_ReportsUnsupportedTypesInPartialSuccess(t *testing.T) {
	svc, err := NewService(&fakeStore{}, 0)
	if err != nil {
		t.Fatalf("creating service: %v", err)
	}

	now := uint64(time.Now().UnixNano())
	resp, err := svc.Export(context.Background(), exportRequest(histogramMetric("h", now)))
	if err != nil {
		t.Fatalf("export: %v", err)
	}

	ps := resp.GetPartialSuccess()
	if got := ps.GetRejectedDataPoints(); got != 1 {
		t.Errorf("expected PartialSuccess.RejectedDataPoints=1 for unsupported type, got %d", got)
	}
	if !strings.Contains(strings.ToLower(ps.GetErrorMessage()), "histogram") {
		t.Errorf("expected PartialSuccess.ErrorMessage to mention the unsupported type, got %q", ps.GetErrorMessage())
	}
}

// errorStore fails every write.
type errorStore struct{}

func (errorStore) InsertBatch(context.Context, storage.WriteBatch) error {
	return errors.New("clickhouse is down")
}

func TestExport_MapsStoreErrorsToUnavailable(t *testing.T) {
	svc, err := NewService(errorStore{}, 0)
	if err != nil {
		t.Fatalf("creating service: %v", err)
	}

	now := uint64(time.Now().UnixNano())
	_, err = svc.Export(context.Background(), exportRequest(gaugeMetric("g", gaugePoint(nil, now, 1.0))))
	if err == nil {
		t.Fatal("expected an error when the store is down")
	}
	if got := status.Code(err); got != codes.Unavailable {
		t.Errorf("expected gRPC status %v for store failure, got %v", codes.Unavailable, got)
	}
}

func TestExport_CountsDroppedDatapoints(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	defer otel.SetMeterProvider(prev)

	svc, err := NewService(&fakeStore{}, 0)
	if err != nil {
		t.Fatalf("creating service: %v", err)
	}

	now := uint64(time.Now().UnixNano())
	if _, err := svc.Export(context.Background(), exportRequest(histogramMetric("h", now))); err != nil {
		t.Fatalf("export: %v", err)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collecting metrics: %v", err)
	}

	const counterName = "otlp_metric_store.datapoints.dropped"
	got, found := sumCounter(rm, counterName)
	if !found {
		t.Fatalf("expected counter %q to be recorded", counterName)
	}
	if got != 1 {
		t.Errorf("expected %q=1 for one dropped histogram point, got %d", counterName, got)
	}
}

// sumCounter totals all data points of an int64 sum instrument by name.
func sumCounter(rm metricdata.ResourceMetrics, name string) (total int64, found bool) {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				total += dp.Value
			}
			found = true
		}
	}
	return total, found
}
