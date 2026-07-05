package ingest

import (
	"sort"
	"testing"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"github.com/ferran/otlp-metric-store/internal/storage"
)

func strAttr(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}}}
}

func gaugePoint(attrs []*commonpb.KeyValue, timeNano uint64, value float64) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		Attributes:   attrs,
		TimeUnixNano: timeNano,
		Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: value},
	}
}

func intGaugePoint(attrs []*commonpb.KeyValue, timeNano uint64, value int64) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		Attributes:   attrs,
		TimeUnixNano: timeNano,
		Value:        &metricspb.NumberDataPoint_AsInt{AsInt: value},
	}
}

func testResourceMetrics(metrics []*metricspb.Metric) []*metricspb.ResourceMetrics {
	return []*metricspb.ResourceMetrics{
		{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{
					strAttr("service.name", "test-service"),
					strAttr("host.name", "test-host"),
				},
			},
			ScopeMetrics: []*metricspb.ScopeMetrics{
				{
					Scope:   &commonpb.InstrumentationScope{Name: "test-scope", Version: "1.0.0"},
					Metrics: metrics,
				},
			},
		},
	}
}

func TestMapResourceMetrics_PointsReferenceMetadataByHash(t *testing.T) {
	now := uint64(time.Now().UnixNano())
	rms := testResourceMetrics([]*metricspb.Metric{
		{
			Name:        "cpu.utilization",
			Description: "CPU utilization percentage",
			Unit:        "%",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
				DataPoints: []*metricspb.NumberDataPoint{
					gaugePoint([]*commonpb.KeyValue{strAttr("cpu", "0")}, now, 42.5),
				},
			}},
		},
	})

	batch := mapResourceMetrics(rms, 0)

	if len(batch.Metadata) != 1 {
		t.Fatalf("expected 1 metadata row, got %d", len(batch.Metadata))
	}
	if len(batch.GaugePoints) != 1 {
		t.Fatalf("expected 1 gauge point, got %d", len(batch.GaugePoints))
	}
	md, pt := batch.Metadata[0], batch.GaugePoints[0]

	if md.MetricHash == 0 {
		t.Error("expected non-zero metric hash")
	}
	if pt.MetricHash != md.MetricHash {
		t.Errorf("point hash %d does not reference metadata hash %d", pt.MetricHash, md.MetricHash)
	}
	if md.MetricName != "cpu.utilization" || md.MetricType != storage.MetricTypeGauge {
		t.Errorf("unexpected metadata: %+v", md)
	}
	if md.ServiceName != "test-service" {
		t.Errorf("expected ServiceName=test-service, got %q", md.ServiceName)
	}
	// Attribute values are stored as canonical JSON, so the string "0"
	// keeps its quotes (an integer 0 would be stored bare).
	if md.Attributes["cpu"] != `"0"` {
		t.Errorf("expected datapoint attributes as canonical JSON in metadata, got %v", md.Attributes)
	}
	if pt.Value != 42.5 {
		t.Errorf("expected Value=42.5, got %f", pt.Value)
	}
}

func TestMapResourceMetrics_DeduplicatesMetadataWithinBatch(t *testing.T) {
	// Fixed mid-day timestamp: two same-day points must collapse to one
	// metadata row (a batch spanning midnight is a different case, covered
	// below).
	ts := uint64(time.Date(2026, 7, 4, 12, 0, 0, 0, time.UTC).UnixNano())
	attrs := []*commonpb.KeyValue{strAttr("cpu", "0")}
	rms := testResourceMetrics([]*metricspb.Metric{
		{
			Name: "cpu.utilization",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
				DataPoints: []*metricspb.NumberDataPoint{
					gaugePoint(attrs, ts, 1.0),
					gaugePoint(attrs, ts+uint64(15*time.Second), 2.0),
				},
			}},
		},
	})

	batch := mapResourceMetrics(rms, 0)

	if len(batch.GaugePoints) != 2 {
		t.Fatalf("expected 2 gauge points, got %d", len(batch.GaugePoints))
	}
	if len(batch.Metadata) != 1 {
		t.Fatalf("expected metadata deduplicated to 1 row, got %d", len(batch.Metadata))
	}
	md := batch.Metadata[0]
	if !md.FirstSeen.Before(md.LastSeen) {
		t.Errorf("expected FirstSeen (%v) < LastSeen (%v)", md.FirstSeen, md.LastSeen)
	}
}

func TestMapResourceMetrics_SeenDateIsUTCCalendarDay(t *testing.T) {
	// 02:00 UTC — in any timezone west of UTC this instant is still the
	// previous local day; SeenDate must be UTC-based regardless of the
	// ingester's timezone.
	ts := time.Date(2026, 7, 4, 2, 0, 0, 0, time.UTC)
	rms := testResourceMetrics([]*metricspb.Metric{
		gaugeMetric("tz.gauge", gaugePoint(nil, uint64(ts.UnixNano()), 1.0)),
	})

	batch := mapResourceMetrics(rms, 0)

	if len(batch.Metadata) != 1 {
		t.Fatalf("expected 1 metadata row, got %d", len(batch.Metadata))
	}
	want := time.Date(2026, 7, 4, 0, 0, 0, 0, time.UTC)
	if !batch.Metadata[0].SeenDate.Equal(want) {
		t.Errorf("expected SeenDate %v, got %v", want, batch.Metadata[0].SeenDate)
	}
}

// One scrape can carry points on both sides of midnight. Each UTC day with
// points needs its own metadata row — otherwise date-scoped metadata reads
// would miss the series on one of the days.
func TestMapResourceMetrics_BatchSpanningMidnightGetsRowPerDay(t *testing.T) {
	before := time.Date(2026, 7, 3, 23, 59, 59, 0, time.UTC)
	after := time.Date(2026, 7, 4, 0, 0, 1, 0, time.UTC)
	rms := testResourceMetrics([]*metricspb.Metric{
		gaugeMetric("midnight.gauge",
			gaugePoint(nil, uint64(before.UnixNano()), 1.0),
			gaugePoint(nil, uint64(after.UnixNano()), 2.0)),
	})

	batch := mapResourceMetrics(rms, 0)

	if len(batch.GaugePoints) != 2 {
		t.Fatalf("expected 2 gauge points, got %d", len(batch.GaugePoints))
	}
	if len(batch.Metadata) != 2 {
		t.Fatalf("expected one metadata row per UTC day, got %d", len(batch.Metadata))
	}

	rows := batch.Metadata
	sort.Slice(rows, func(i, j int) bool { return rows[i].SeenDate.Before(rows[j].SeenDate) })
	if rows[0].MetricHash != rows[1].MetricHash {
		t.Error("expected the same series hash on both days")
	}
	if !rows[0].SeenDate.Equal(storage.SeenDateOf(before)) || !rows[1].SeenDate.Equal(storage.SeenDateOf(after)) {
		t.Errorf("expected SeenDates %v and %v, got %v and %v",
			storage.SeenDateOf(before), storage.SeenDateOf(after), rows[0].SeenDate, rows[1].SeenDate)
	}
	// Each day's row tracks only that day's points.
	if !rows[0].FirstSeen.Equal(before) || !rows[0].LastSeen.Equal(before) {
		t.Errorf("expected day-1 row FirstSeen=LastSeen=%v, got %v..%v", before, rows[0].FirstSeen, rows[0].LastSeen)
	}
	if !rows[1].FirstSeen.Equal(after) || !rows[1].LastSeen.Equal(after) {
		t.Errorf("expected day-2 row FirstSeen=LastSeen=%v, got %v..%v", after, rows[1].FirstSeen, rows[1].LastSeen)
	}
}

func TestMapResourceMetrics_DistinctAttributesGetDistinctSeries(t *testing.T) {
	now := uint64(time.Now().UnixNano())
	rms := testResourceMetrics([]*metricspb.Metric{
		{
			Name: "cpu.utilization",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
				DataPoints: []*metricspb.NumberDataPoint{
					gaugePoint([]*commonpb.KeyValue{strAttr("cpu", "0")}, now, 1.0),
					gaugePoint([]*commonpb.KeyValue{strAttr("cpu", "1")}, now, 2.0),
				},
			}},
		},
	})

	batch := mapResourceMetrics(rms, 0)

	if len(batch.Metadata) != 2 {
		t.Fatalf("expected 2 metadata rows for 2 series, got %d", len(batch.Metadata))
	}
	if batch.Metadata[0].MetricHash == batch.Metadata[1].MetricHash {
		t.Error("distinct datapoint attributes must produce distinct series hashes")
	}
}

// A Gauge and a Sum sharing name and attributes are different OTLP streams
// and must not alias to the same series hash — likewise for unit and
// temporality variations.
func TestMapResourceMetrics_TypeUnitAndTemporalityAreIdentity(t *testing.T) {
	now := uint64(time.Now().UnixNano())
	point := func() *metricspb.NumberDataPoint { return gaugePoint(nil, now, 1.0) }
	sum := func(temporality metricspb.AggregationTemporality, monotonic bool, unit string) *metricspb.Metric {
		return &metricspb.Metric{
			Name: "queue.depth",
			Unit: unit,
			Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
				AggregationTemporality: temporality,
				IsMonotonic:            monotonic,
				DataPoints:             []*metricspb.NumberDataPoint{point()},
			}},
		}
	}

	rms := testResourceMetrics([]*metricspb.Metric{
		{
			Name: "queue.depth",
			Unit: "{item}",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
				DataPoints: []*metricspb.NumberDataPoint{point()},
			}},
		},
		sum(metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA, false, "{item}"),
		sum(metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE, false, "{item}"),
		sum(metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE, true, "{item}"),
		sum(metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE, true, "{thing}"),
	})

	batch := mapResourceMetrics(rms, 0)

	if len(batch.Metadata) != 5 {
		t.Fatalf("expected 5 distinct series (type/temporality/monotonicity/unit variants), got %d", len(batch.Metadata))
	}
	seen := map[uint64]bool{}
	for _, md := range batch.Metadata {
		if seen[md.MetricHash] {
			t.Fatalf("series hash %d aliased across streams with different identity fields", md.MetricHash)
		}
		seen[md.MetricHash] = true
	}
}

// Attribute values keep their OTLP type in the identity: integer 200 and
// string "200" are different series.
func TestMapResourceMetrics_AttributeValueTypesAreIdentity(t *testing.T) {
	now := uint64(time.Now().UnixNano())
	intAttr := &commonpb.KeyValue{
		Key:   "status_code",
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 200}},
	}
	rms := testResourceMetrics([]*metricspb.Metric{
		{
			Name: "http.requests",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
				DataPoints: []*metricspb.NumberDataPoint{
					gaugePoint([]*commonpb.KeyValue{intAttr}, now, 1.0),
					gaugePoint([]*commonpb.KeyValue{strAttr("status_code", "200")}, now, 2.0),
				},
			}},
		},
	})

	batch := mapResourceMetrics(rms, 0)

	if len(batch.Metadata) != 2 {
		t.Fatalf("expected int 200 and string \"200\" to map to 2 series, got %d", len(batch.Metadata))
	}
	byJSON := map[string]bool{}
	for _, md := range batch.Metadata {
		byJSON[md.Attributes["status_code"]] = true
	}
	if !byJSON[`200`] || !byJSON[`"200"`] {
		t.Errorf("expected stored attributes to distinguish int 200 from string \"200\", got %v", byJSON)
	}
}

func TestMapResourceMetrics_SchemaURLsAreIdentity(t *testing.T) {
	now := uint64(time.Now().UnixNano())
	metric := gaugeMetric("schema.gauge", gaugePoint(nil, now, 1.0))
	rms := []*metricspb.ResourceMetrics{
		{
			SchemaUrl: "https://opentelemetry.io/schemas/1.24.0",
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				strAttr("service.name", "test-service"),
			}},
			ScopeMetrics: []*metricspb.ScopeMetrics{
				{
					SchemaUrl: "https://opentelemetry.io/schemas/1.24.0",
					Scope:     &commonpb.InstrumentationScope{Name: "test-scope", Version: "1.0.0"},
					Metrics:   []*metricspb.Metric{metric},
				},
			},
		},
		{
			SchemaUrl: "https://opentelemetry.io/schemas/1.25.0",
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				strAttr("service.name", "test-service"),
			}},
			ScopeMetrics: []*metricspb.ScopeMetrics{
				{
					SchemaUrl: "https://opentelemetry.io/schemas/1.25.0",
					Scope:     &commonpb.InstrumentationScope{Name: "test-scope", Version: "1.0.0"},
					Metrics:   []*metricspb.Metric{metric},
				},
			},
		},
	}

	batch := mapResourceMetrics(rms, 0)

	if len(batch.Metadata) != 2 {
		t.Fatalf("expected schema URL change to produce 2 series, got %d", len(batch.Metadata))
	}
	if batch.Metadata[0].MetricHash == batch.Metadata[1].MetricHash {
		t.Fatal("schema URL changes must not share a series hash")
	}
}

func TestMapResourceMetrics_SumCarriesTemporalityAndMonotonicity(t *testing.T) {
	now := uint64(time.Now().UnixNano())
	rms := testResourceMetrics([]*metricspb.Metric{
		{
			Name: "http.requests.total",
			Unit: "{request}",
			Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
				IsMonotonic:            true,
				DataPoints: []*metricspb.NumberDataPoint{
					gaugePoint([]*commonpb.KeyValue{strAttr("method", "GET")}, now, 1234),
				},
			}},
		},
	})

	batch := mapResourceMetrics(rms, 0)

	if len(batch.SumPoints) != 1 || len(batch.Metadata) != 1 {
		t.Fatalf("expected 1 sum point and 1 metadata row, got %d/%d", len(batch.SumPoints), len(batch.Metadata))
	}
	md := batch.Metadata[0]
	if md.MetricType != storage.MetricTypeSum {
		t.Errorf("expected MetricType=sum, got %q", md.MetricType)
	}
	if md.SumAggregationTemporality != int32(metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE) {
		t.Errorf("expected cumulative temporality, got %d", md.SumAggregationTemporality)
	}
	if !md.SumIsMonotonic {
		t.Error("expected SumIsMonotonic=true")
	}
}

func TestMapResourceMetrics_UnsupportedTypesAreSkipped(t *testing.T) {
	rms := testResourceMetrics([]*metricspb.Metric{
		{
			Name: "request.duration",
			Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
				DataPoints: []*metricspb.HistogramDataPoint{{}},
			}},
		},
	})

	batch := mapResourceMetrics(rms, 0)

	if len(batch.Metadata) != 0 || len(batch.GaugePoints) != 0 || len(batch.SumPoints) != 0 {
		t.Errorf("expected empty batch for unsupported metric type, got %+v", batch)
	}
}

func TestMapResourceMetrics_RejectsInvalidNumericPoints(t *testing.T) {
	now := uint64(time.Now().UnixNano())
	noRecordedValue := &metricspb.NumberDataPoint{TimeUnixNano: now}
	invalidTimestamp := gaugePoint(nil, maxUnixNano+1, 1.0)
	unsafeInt := intGaugePoint(nil, now, maxExactFloat64Int+1)
	validInt := intGaugePoint(nil, now, maxExactFloat64Int)

	batch := mapResourceMetrics(testResourceMetrics([]*metricspb.Metric{
		gaugeMetric("numeric.gauge", noRecordedValue, invalidTimestamp, unsafeInt, validInt),
	}), 0)

	if len(batch.GaugePoints) != 1 {
		t.Fatalf("expected only the exactly representable int point to be stored, got %d", len(batch.GaugePoints))
	}
	if batch.GaugePoints[0].Value != float64(maxExactFloat64Int) {
		t.Errorf("expected stored value %f, got %f", float64(maxExactFloat64Int), batch.GaugePoints[0].Value)
	}
	if batch.Rejected.NoRecordedValue != 1 {
		t.Errorf("expected 1 no-recorded-value rejection, got %d", batch.Rejected.NoRecordedValue)
	}
	if batch.Rejected.InvalidTimestamp != 1 {
		t.Errorf("expected 1 invalid-timestamp rejection, got %d", batch.Rejected.InvalidTimestamp)
	}
	if batch.Rejected.UnsafeInteger != 1 {
		t.Errorf("expected 1 unsafe-integer rejection, got %d", batch.Rejected.UnsafeInteger)
	}
}
