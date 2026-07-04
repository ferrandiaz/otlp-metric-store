package ingest

import (
	"context"
	"log"
	"net"
	"testing"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/ferran/otlp-metric-store/internal/storage"
)

// fakeStore records inserted rows for assertions.
type fakeStore struct {
	metadata    []storage.MetadataRow
	gaugePoints []storage.NumberPointRow
	sumPoints   []storage.NumberPointRow
}

func (f *fakeStore) InsertBatch(_ context.Context, batch storage.WriteBatch) error {
	f.metadata = append(f.metadata, batch.Metadata...)
	f.gaugePoints = append(f.gaugePoints, batch.Points[storage.MetricTypeGauge]...)
	f.sumPoints = append(f.sumPoints, batch.Points[storage.MetricTypeSum]...)
	return nil
}

func TestMetricsServiceServer_Export(t *testing.T) {
	client, closer := server(t, &fakeStore{})
	defer closer()

	resp, err := client.Export(context.Background(), &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{
			{
				ScopeMetrics: []*metricspb.ScopeMetrics{},
				SchemaUrl:    "github.com/ferran/otlp-metric-store",
			},
		},
	})
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	if ps := resp.GetPartialSuccess(); ps.GetRejectedDataPoints() != 0 || ps.GetErrorMessage() != "" {
		t.Errorf("expected empty PartialSuccess, got %v", ps)
	}
}

func TestMetricsServiceServer_Export_WritesToStore(t *testing.T) {
	store := &fakeStore{}
	client, closer := server(t, store)
	defer closer()

	now := uint64(time.Now().UnixNano())
	_, err := client.Export(context.Background(), &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: testResourceMetrics([]*metricspb.Metric{
			gaugeMetric("test.gauge", gaugePoint(nil, now, 7)),
		}),
	})
	if err != nil {
		t.Fatalf("exporting metrics: %v", err)
	}

	if len(store.metadata) != 1 {
		t.Fatalf("expected 1 metadata row inserted, got %d", len(store.metadata))
	}
	if len(store.gaugePoints) != 1 {
		t.Fatalf("expected 1 gauge point inserted, got %d", len(store.gaugePoints))
	}
	if store.gaugePoints[0].MetricHash != store.metadata[0].MetricHash {
		t.Error("inserted point does not reference inserted metadata by hash")
	}
}

func server(t *testing.T, store storage.MetricsStore) (colmetricspb.MetricsServiceClient, func()) {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)

	svc, err := NewService(store, 0)
	if err != nil {
		t.Fatalf("creating service: %v", err)
	}

	baseServer := grpc.NewServer()
	colmetricspb.RegisterMetricsServiceServer(baseServer, svc)
	go func() {
		if err := baseServer.Serve(lis); err != nil {
			log.Printf("error serving server: %v", err)
		}
	}()

	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("error connecting to server: %v", err)
	}

	closer := func() {
		if err := lis.Close(); err != nil {
			log.Printf("error closing listener: %v", err)
		}
		baseServer.Stop()
	}

	return colmetricspb.NewMetricsServiceClient(conn), closer
}
