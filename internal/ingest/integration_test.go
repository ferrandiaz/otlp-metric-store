//go:build integration

package ingest

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"

	"github.com/ferran/otlp-metric-store/internal/storage"
)

// One ClickHouse container is shared by the whole package; every test gets
// its own temporary database, created in setupClickHouse and dropped by
// t.Cleanup, so tests are isolated and nothing outlives the run.
var (
	clickhouseAddr string
	adminStore     *storage.ClickHouseMetricsStore
	dbSeq          atomic.Int64
)

func TestMain(m *testing.M) {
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
	if err != nil {
		log.Fatalf("starting clickhouse container: %v", err)
	}

	host, err := ctr.Host(ctx)
	if err != nil {
		log.Fatalf("getting container host: %v", err)
	}
	mappedPort, err := ctr.MappedPort(ctx, "9000/tcp")
	if err != nil {
		log.Fatalf("getting mapped port: %v", err)
	}
	clickhouseAddr = fmt.Sprintf("%s:%s", host, mappedPort.Port())

	// Administrative connection on the default database, used only to
	// create and drop the per-test databases.
	adminStore, err = storage.NewClickHouseMetricsStore(ctx, clickhouseAddr, "default", "default", "test")
	if err != nil {
		log.Fatalf("creating admin clickhouse connection: %v", err)
	}

	code := m.Run()

	_ = adminStore.Close()
	if err := ctr.Terminate(ctx); err != nil {
		log.Printf("terminating clickhouse container: %v", err)
	}
	os.Exit(code)
}

// setupClickHouse creates a temporary database for the test, returns a
// store connected to it with tables created, and registers cleanup that
// drops the database.
func setupClickHouse(t *testing.T) (*storage.ClickHouseMetricsStore, string) {
	t.Helper()
	ctx := context.Background()

	dbName := fmt.Sprintf("it_%s_%d", sanitizeDBName(t.Name()), dbSeq.Add(1))
	if err := adminStore.Conn().Exec(ctx, "CREATE DATABASE "+dbName); err != nil {
		t.Fatalf("creating temp database %s: %v", dbName, err)
	}
	t.Cleanup(func() {
		if err := adminStore.Conn().Exec(context.Background(), "DROP DATABASE IF EXISTS "+dbName); err != nil {
			t.Errorf("dropping temp database %s: %v", dbName, err)
		}
	})

	store, err := storage.NewClickHouseMetricsStore(ctx, clickhouseAddr, dbName, "default", "test")
	if err != nil {
		t.Fatalf("connecting to temp database %s: %v", dbName, err)
	}
	t.Cleanup(func() { _ = store.Close() })

	if err := store.CreateTables(ctx); err != nil {
		t.Fatalf("creating tables in %s: %v", dbName, err)
	}
	return store, dbName
}

// sanitizeDBName maps a test name onto a safe ClickHouse identifier.
func sanitizeDBName(name string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '_':
			return r
		case r >= 'A' && r <= 'Z':
			return r + ('a' - 'A')
		default:
			return '_'
		}
	}, name)
}

func TestCreateTables(t *testing.T) {
	store, dbName := setupClickHouse(t)
	ctx := context.Background()

	expectedTables := []string{
		"otel_metrics_metadata",
		"otel_metrics_gauge",
		"otel_metrics_sum",
	}

	for _, table := range expectedTables {
		var count uint64
		err := store.Conn().QueryRow(ctx,
			"SELECT count() FROM system.tables WHERE database = $1 AND name = $2", dbName, table,
		).Scan(&count)
		if err != nil {
			t.Fatalf("querying system.tables for %s: %v", table, err)
		}
		if count != 1 {
			t.Errorf("expected table %s to exist in %s, got count=%d", table, dbName, count)
		}
	}
}

// decoratedGaugeQuery is the canonical read documented in docs/clickhouse-design.md:
// resolve series through the metadata table by (time window, metric name),
// collapse the per-day rows with GROUP BY, then fetch and decorate the
// points. The IN predicate is what lets the value table's (MetricHash,
// TimeUnix) primary index prune.
const decoratedGaugeQuery = `
WITH series AS (
    SELECT MetricHash,
           anyLast(ServiceName) AS ServiceName,
           anyLast(MetricUnit)  AS MetricUnit,
           anyLast(Attributes)  AS Attributes
    FROM otel_metrics_metadata
    WHERE MetricName = $1
      AND SeenDate BETWEEN toDate(fromUnixTimestamp64Nano($2)) AND toDate(fromUnixTimestamp64Nano($3))
    GROUP BY MetricHash
)
SELECT g.TimeUnix, g.Value, s.ServiceName, s.MetricUnit, s.Attributes
FROM otel_metrics_gauge AS g
INNER JOIN series AS s ON g.MetricHash = s.MetricHash
WHERE g.MetricHash IN (SELECT MetricHash FROM series)
  AND g.TimeUnix BETWEEN fromUnixTimestamp64Nano($2) AND fromUnixTimestamp64Nano($3)
  AND bitAnd(g.Flags, 1) = 0
ORDER BY g.TimeUnix`

type decoratedPoint struct {
	timeUnix    time.Time
	value       float64
	serviceName string
	unit        string
	attributes  map[string]string
}

func queryDecoratedGauge(t *testing.T, store *storage.ClickHouseMetricsStore, name string, from, to time.Time) []decoratedPoint {
	t.Helper()
	rows, err := store.Conn().Query(context.Background(), decoratedGaugeQuery,
		name, from.UnixNano(), to.UnixNano())
	if err != nil {
		t.Fatalf("running decorated gauge query: %v", err)
	}
	defer rows.Close()

	var points []decoratedPoint
	for rows.Next() {
		var p decoratedPoint
		if err := rows.Scan(&p.timeUnix, &p.value, &p.serviceName, &p.unit, &p.attributes); err != nil {
			t.Fatalf("scanning decorated point: %v", err)
		}
		points = append(points, p)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating decorated points: %v", err)
	}
	return points
}

// The core read path: a time window plus a metric name returns each data
// point exactly once, decorated with its series metadata.
func TestDecoratedLookupByTimeWindowAndName(t *testing.T) {
	store, _ := setupClickHouse(t)
	ctx := context.Background()

	now := time.Now()
	batch := mapResourceMetrics(testResourceMetrics([]*metricspb.Metric{
		{
			Name:        "cpu.utilization",
			Description: "CPU utilization percentage",
			Unit:        "%",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
				DataPoints: []*metricspb.NumberDataPoint{
					gaugePoint([]*commonpb.KeyValue{strAttr("cpu", "0")}, uint64(now.UnixNano()), 42.5),
				},
			}},
		},
	}), 0)
	if err := store.InsertBatch(ctx, batch.WriteBatch()); err != nil {
		t.Fatalf("inserting batch: %v", err)
	}

	points := queryDecoratedGauge(t, store, "cpu.utilization", now.Add(-time.Hour), now.Add(time.Hour))
	if len(points) != 1 {
		t.Fatalf("expected exactly 1 decorated point, got %d", len(points))
	}
	p := points[0]
	if p.value != 42.5 {
		t.Errorf("expected Value=42.5, got %f", p.value)
	}
	if p.serviceName != "test-service" {
		t.Errorf("expected ServiceName=test-service, got %s", p.serviceName)
	}
	if p.unit != "%" {
		t.Errorf("expected MetricUnit=%%, got %s", p.unit)
	}
	// Attribute values are canonical JSON: the string "0" keeps its quotes.
	if p.attributes["cpu"] != `"0"` {
		t.Errorf(`expected Attributes['cpu']="0" (canonical JSON), got %v`, p.attributes)
	}

	// The same window with a different name matches nothing.
	if other := queryDecoratedGauge(t, store, "memory.usage", now.Add(-time.Hour), now.Add(time.Hour)); len(other) != 0 {
		t.Errorf("expected no points for a different metric name, got %d", len(other))
	}
}

// A series that reports across several days has one metadata row per day.
// The decorated read must return each in-window point exactly once — the
// GROUP BY in the series subquery is what prevents the per-day rows from
// fanning out the join.
func TestDecoratedQueryAcrossDaysDoesNotFanOut(t *testing.T) {
	store, _ := setupClickHouse(t)
	ctx := context.Background()

	now := time.Now()
	stamps := []time.Time{now.Add(-48 * time.Hour), now.Add(-24 * time.Hour), now}
	for i, ts := range stamps {
		batch := mapResourceMetrics(testResourceMetrics([]*metricspb.Metric{
			gaugeMetric("longlived.gauge", gaugePoint(nil, uint64(ts.UnixNano()), float64(i))),
		}), 0)
		if err := store.InsertBatch(ctx, batch.WriteBatch()); err != nil {
			t.Fatalf("inserting batch %d: %v", i, err)
		}
	}

	// Per-day model: one metadata row per day the series was seen.
	var metadataRows uint64
	if err := store.Conn().QueryRow(ctx,
		"SELECT count() FROM otel_metrics_metadata FINAL WHERE MetricName = 'longlived.gauge'",
	).Scan(&metadataRows); err != nil {
		t.Fatalf("counting metadata rows: %v", err)
	}
	if metadataRows != 3 {
		t.Errorf("expected 3 per-day metadata rows, got %d", metadataRows)
	}

	// A window covering the last two points returns exactly those two,
	// decorated once each — not multiplied by the number of metadata rows.
	points := queryDecoratedGauge(t, store, "longlived.gauge", now.Add(-25*time.Hour), now.Add(time.Hour))
	if len(points) != 2 {
		t.Fatalf("expected exactly 2 decorated points in the window, got %d", len(points))
	}
	if points[0].value != 1 || points[1].value != 2 {
		t.Errorf("expected the -24h and now points (values 1, 2), got %f, %f", points[0].value, points[1].value)
	}

	// The whole lifetime returns all three points, still exactly once each.
	all := queryDecoratedGauge(t, store, "longlived.gauge", now.Add(-49*time.Hour), now.Add(time.Hour))
	if len(all) != 3 {
		t.Fatalf("expected exactly 3 decorated points over the series lifetime, got %d", len(all))
	}
}

func TestInsertsGoThroughAsyncInsertQueue(t *testing.T) {
	store, dbName := setupClickHouse(t)
	ctx := context.Background()

	now := uint64(time.Now().UnixNano())
	batch := mapResourceMetrics(testResourceMetrics([]*metricspb.Metric{
		gaugeMetric("async.gauge", gaugePoint(nil, now, 1.0)),
	}), 0)
	if err := store.InsertBatch(ctx, batch.WriteBatch()); err != nil {
		t.Fatalf("inserting batch: %v", err)
	}

	// wait_for_async_insert=1 means the insert above was ACKed only after
	// the async buffer flushed, so the data must be queryable now.
	var value float64
	if err := store.Conn().QueryRow(ctx,
		"SELECT Value FROM otel_metrics_gauge WHERE MetricHash = $1", batch.GaugePoints[0].MetricHash,
	).Scan(&value); err != nil {
		t.Fatalf("querying gauge point after ACK: %v", err)
	}
	if value != 1.0 {
		t.Errorf("expected Value=1.0, got %f", value)
	}

	// Confirm the inserts were routed through the server's async insert
	// queue rather than executed as plain synchronous inserts. The log is
	// server-global, so filter on this test's database.
	if err := store.Conn().Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatalf("flushing logs: %v", err)
	}
	var asyncInserts uint64
	if err := store.Conn().QueryRow(ctx,
		"SELECT count() FROM system.asynchronous_insert_log WHERE status = 'Ok' AND database = $1", dbName,
	).Scan(&asyncInserts); err != nil {
		t.Fatalf("querying asynchronous_insert_log: %v", err)
	}
	if asyncInserts < 2 {
		t.Errorf("expected at least 2 async inserts (metadata + gauge), got %d", asyncInserts)
	}
	// Note: the pin of async_insert/wait_for_async_insert on the client
	// connection is guarded by a unit test in internal/storage — the
	// system.settings `changed` flag cannot express it on servers where
	// the default is already on.
}

func TestMetadataDeduplicatesAcrossInserts(t *testing.T) {
	store, _ := setupClickHouse(t)
	ctx := context.Background()

	// Same series exported twice on the same UTC day (fixed mid-day
	// timestamps so the scrapes cannot straddle midnight) — metadata must
	// collapse to one row for that day while both points are kept.
	ts := uint64(time.Date(2026, 7, 4, 12, 0, 0, 0, time.UTC).UnixNano())
	scrapes := [][]*metricspb.ResourceMetrics{
		testResourceMetrics([]*metricspb.Metric{gaugeMetric("dedup.gauge", gaugePoint(nil, ts, 1.0))}),
		testResourceMetrics([]*metricspb.Metric{gaugeMetric("dedup.gauge", gaugePoint(nil, ts+uint64(15*time.Second), 2.0))}),
	}
	for i, rms := range scrapes {
		batch := mapResourceMetrics(rms, 0)
		if err := store.InsertBatch(ctx, batch.WriteBatch()); err != nil {
			t.Fatalf("inserting batch (scrape %d): %v", i, err)
		}
	}

	// Merges are not guaranteed to have run; FINAL forces collapse at read time.
	var metadataCount uint64
	if err := store.Conn().QueryRow(ctx,
		"SELECT count() FROM otel_metrics_metadata FINAL WHERE MetricName = 'dedup.gauge'",
	).Scan(&metadataCount); err != nil {
		t.Fatalf("counting metadata rows: %v", err)
	}
	if metadataCount != 1 {
		t.Errorf("expected 1 deduplicated metadata row, got %d", metadataCount)
	}

	var pointCount uint64
	if err := store.Conn().QueryRow(ctx,
		"SELECT count() FROM otel_metrics_gauge",
	).Scan(&pointCount); err != nil {
		t.Fatalf("counting gauge points: %v", err)
	}
	if pointCount != 2 {
		t.Errorf("expected 2 gauge points, got %d", pointCount)
	}

	// The second scrape must advance LastSeen — this is why metadata is
	// re-written every request instead of being deduplicated client-side.
	var firstSeen, lastSeen time.Time
	if err := store.Conn().QueryRow(ctx,
		"SELECT min(FirstSeen), max(LastSeen) FROM otel_metrics_metadata WHERE MetricName = 'dedup.gauge'",
	).Scan(&firstSeen, &lastSeen); err != nil {
		t.Fatalf("querying FirstSeen/LastSeen: %v", err)
	}
	if !lastSeen.After(firstSeen) {
		t.Errorf("expected LastSeen (%v) to advance past FirstSeen (%v) across scrapes", lastSeen, firstSeen)
	}
}

// The expected query shape is time window + metric name: the name resolves
// to hashes through the metadata table, and the hashes drive the value
// table's (MetricHash, TimeUnix) primary index. Verify with EXPLAIN that
// the hash-scoped read prunes far beyond what the time filter alone can
// (daily partition pruning only).
func TestHashScopedReadPrunesValueTable(t *testing.T) {
	store, _ := setupClickHouse(t)
	ctx := context.Background()

	// Two daily partitions with interleaved series; day 1 is big enough to
	// span several 8192-row index granules.
	const (
		day1Points = 60000
		day2Points = 6000
		series     = 16
	)
	day1 := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	day2 := day1.Add(24 * time.Hour)
	rows := make([]storage.NumberPointRow, 0, day1Points+day2Points)
	appendDay := func(day time.Time, n int) {
		spacing := 24 * time.Hour / time.Duration(n)
		for i := 0; i < n; i++ {
			rows = append(rows, storage.NumberPointRow{
				MetricHash:    uint64(1000 + i%series),
				StartTimeUnix: day,
				TimeUnix:      day.Add(time.Duration(i) * spacing),
				Value:         float64(i),
			})
		}
	}
	appendDay(day1, day1Points)
	appendDay(day2, day2Points)
	if err := store.InsertBatch(ctx, storage.WriteBatch{
		Points: map[storage.MetricType][]storage.NumberPointRow{storage.MetricTypeGauge: rows},
	}); err != nil {
		t.Fatalf("inserting points: %v", err)
	}

	// A 2-hour window on day 1: 1/12 of that day's points.
	from, to := day1.Add(10*time.Hour), day1.Add(12*time.Hour)
	timeWindow := fmt.Sprintf(
		"TimeUnix >= fromUnixTimestamp64Nano(%d) AND TimeUnix < fromUnixTimestamp64Nano(%d)",
		from.UnixNano(), to.UnixNano(),
	)

	var count uint64
	if err := store.Conn().QueryRow(ctx,
		"SELECT count() FROM otel_metrics_gauge WHERE "+timeWindow,
	).Scan(&count); err != nil {
		t.Fatalf("counting points in window: %v", err)
	}
	if count != day1Points/12 {
		t.Fatalf("expected %d points in the window, got %d", day1Points/12, count)
	}

	timeOnly := explainIndexes(t, store, "SELECT count() FROM otel_metrics_gauge WHERE "+timeWindow)
	hashScoped := explainIndexes(t, store,
		"SELECT count() FROM otel_metrics_gauge WHERE MetricHash IN (1000, 1001) AND "+timeWindow)

	// Time-only: partition pruning must skip day 2 (selected granules stay
	// below the two-day total), but within day 1 the hash-leading key
	// cannot prune further.
	if timeOnly.selected >= timeOnly.total {
		t.Errorf("expected the time filter to prune the day-2 partition, selected %d/%d:\n%s",
			timeOnly.selected, timeOnly.total, timeOnly.plan)
	}

	// Hash-scoped: the primary index must be keyed by MetricHash and prune
	// well beyond partition level (2 of 16 series ≈ 1/8 of day 1).
	if !hashScoped.primaryKeyUsesMetricHash {
		t.Errorf("expected the PrimaryKey index to use MetricHash:\n%s", hashScoped.plan)
	}
	if hashScoped.selected*3 > timeOnly.selected {
		t.Errorf("expected the hash-scoped read (%d granules) to prune far below the time-only read (%d granules):\n%s",
			hashScoped.selected, timeOnly.selected, hashScoped.plan)
	}
}

// explainResult summarizes an EXPLAIN indexes=1 plan: the granule
// selectivity of the final index stage and whether the PrimaryKey section
// lists MetricHash as a key.
type explainResult struct {
	selected, total          int
	primaryKeyUsesMetricHash bool
	plan                     string
}

func explainIndexes(t *testing.T, store *storage.ClickHouseMetricsStore, query string) explainResult {
	t.Helper()
	rows, err := store.Conn().Query(context.Background(), "EXPLAIN indexes = 1 "+query)
	if err != nil {
		t.Fatalf("running EXPLAIN: %v", err)
	}
	defer rows.Close()

	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scanning EXPLAIN row: %v", err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating EXPLAIN rows: %v", err)
	}

	res := explainResult{selected: -1, plan: strings.Join(lines, "\n")}
	inPrimaryKey := false
	for _, raw := range lines {
		line := strings.TrimSpace(raw)
		switch {
		case line == "PrimaryKey":
			inPrimaryKey = true
		case inPrimaryKey && strings.Contains(line, "MetricHash"):
			res.primaryKeyUsesMetricHash = true
		}
		// Track granule stats across all index stages: the last line is
		// the final selectivity, the max denominator the table-wide total.
		var sel, tot int
		if _, err := fmt.Sscanf(line, "Granules: %d/%d", &sel, &tot); err == nil {
			res.selected = sel
			if tot > res.total {
				res.total = tot
			}
		}
	}
	if res.selected < 0 {
		t.Fatalf("EXPLAIN output has no granule stats:\n%s", res.plan)
	}
	return res
}

func TestGRPCToClickHouse(t *testing.T) {
	store, _ := setupClickHouse(t)
	ctx := context.Background()

	client, closer := server(t, store)
	defer closer()

	// Send a sum metric via gRPC.
	now := time.Now()
	_, err := client.Export(ctx, &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: testResourceMetrics([]*metricspb.Metric{
			{
				Name: "e2e.requests.total",
				Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
					AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
					IsMonotonic:            true,
					DataPoints: []*metricspb.NumberDataPoint{
						gaugePoint([]*commonpb.KeyValue{strAttr("method", "GET")}, uint64(now.UnixNano()), 99),
					},
				}},
			},
		}),
	})
	if err != nil {
		t.Fatalf("exporting metrics via grpc: %v", err)
	}

	// Resolve the point through the documented time-window + name read.
	var (
		svcName     string
		isMonotonic bool
		value       float64
	)
	err = store.Conn().QueryRow(ctx, `
		WITH series AS (
			SELECT MetricHash,
			       anyLast(ServiceName)    AS ServiceName,
			       anyLast(SumIsMonotonic) AS SumIsMonotonic
			FROM otel_metrics_metadata
			WHERE MetricName = 'e2e.requests.total'
			  AND SeenDate BETWEEN toDate(fromUnixTimestamp64Nano($1)) AND toDate(fromUnixTimestamp64Nano($2))
			GROUP BY MetricHash
		)
		SELECT s.ServiceName, s.SumIsMonotonic, p.Value
		FROM otel_metrics_sum AS p
		INNER JOIN series AS s ON p.MetricHash = s.MetricHash
		WHERE p.MetricHash IN (SELECT MetricHash FROM series)
		  AND p.TimeUnix BETWEEN fromUnixTimestamp64Nano($1) AND fromUnixTimestamp64Nano($2)`,
		now.Add(-time.Hour).UnixNano(), now.Add(time.Hour).UnixNano(),
	).Scan(&svcName, &isMonotonic, &value)
	if err != nil {
		t.Fatalf("querying clickhouse: %v", err)
	}
	if svcName != "test-service" {
		t.Errorf("expected ServiceName=test-service, got %s", svcName)
	}
	if !isMonotonic {
		t.Error("expected SumIsMonotonic=true")
	}
	if value != 99 {
		t.Errorf("expected Value=99, got %f", value)
	}
}
