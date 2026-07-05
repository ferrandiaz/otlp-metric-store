package ingest

import (
	"fmt"
	"sort"
	"strings"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"github.com/ferran/otlp-metric-store/internal/otlpattr"
	"github.com/ferran/otlp-metric-store/internal/serieshash"
	"github.com/ferran/otlp-metric-store/internal/storage"
)

// Batch is the result of mapping one OTLP export request: deduplicated
// series metadata, the data points referencing it by hash, and counts of
// data points that were rejected instead of mapped.
type Batch struct {
	Metadata    []storage.MetadataRow
	GaugePoints []storage.NumberPointRow
	SumPoints   []storage.NumberPointRow
	Rejected    RejectionStats
}

// WriteBatch converts the mapped rows into the storage write shape.
func (b Batch) WriteBatch() storage.WriteBatch {
	w := storage.WriteBatch{Metadata: b.Metadata}
	if len(b.GaugePoints) > 0 || len(b.SumPoints) > 0 {
		w.Points = make(map[storage.MetricType][]storage.NumberPointRow, 2)
		if len(b.GaugePoints) > 0 {
			w.Points[storage.MetricTypeGauge] = b.GaugePoints
		}
		if len(b.SumPoints) > 0 {
			w.Points[storage.MetricTypeSum] = b.SumPoints
		}
	}
	return w
}

// RejectionStats counts data points that were not stored, by reason.
type RejectionStats struct {
	// OutsideTimeWindow counts points whose timestamp deviated more than
	// the configured leeway from the server clock.
	OutsideTimeWindow int64
	// InvalidTimestamp counts points whose Unix-nanosecond timestamps do
	// not fit in Go/ClickHouse DateTime64 conversion.
	InvalidTimestamp int64
	// NoRecordedValue counts numeric points that intentionally carry no
	// value. They are not stored as zero because that would fabricate a
	// measurement.
	NoRecordedValue int64
	// UnsafeInteger counts int64 numeric points that cannot be represented
	// exactly in the current Float64 value column.
	UnsafeInteger int64
	// UnsupportedType counts points of metric types this store does not
	// persist yet, keyed by type name.
	UnsupportedType map[string]int64
}

func (r *RejectionStats) addUnsupported(metricType string, n int) {
	if n == 0 {
		return
	}
	if r.UnsupportedType == nil {
		r.UnsupportedType = map[string]int64{}
	}
	r.UnsupportedType[metricType] += int64(n)
}

// Total returns the number of rejected data points across all reasons.
func (r RejectionStats) Total() int64 {
	total := r.OutsideTimeWindow + r.InvalidTimestamp + r.NoRecordedValue + r.UnsafeInteger
	for _, n := range r.UnsupportedType {
		total += n
	}
	return total
}

// Message renders a human-readable summary suitable for an OTLP
// PartialSuccess response, or "" when nothing was rejected.
func (r RejectionStats) Message() string {
	if r.Total() == 0 {
		return ""
	}
	var parts []string
	if r.OutsideTimeWindow > 0 {
		parts = append(parts, fmt.Sprintf("%d data point(s) outside the timestamp leeway window", r.OutsideTimeWindow))
	}
	if r.InvalidTimestamp > 0 {
		parts = append(parts, fmt.Sprintf("%d data point(s) with invalid timestamps", r.InvalidTimestamp))
	}
	if r.NoRecordedValue > 0 {
		parts = append(parts, fmt.Sprintf("%d data point(s) with no recorded value", r.NoRecordedValue))
	}
	if r.UnsafeInteger > 0 {
		parts = append(parts, fmt.Sprintf("%d integer data point(s) outside the exact Float64 range", r.UnsafeInteger))
	}
	types := make([]string, 0, len(r.UnsupportedType))
	for t := range r.UnsupportedType {
		types = append(types, t)
	}
	sort.Strings(types)
	for _, t := range types {
		parts = append(parts, fmt.Sprintf("%d unsupported %s data point(s)", r.UnsupportedType[t], t))
	}
	return "rejected " + strings.Join(parts, "; ")
}

// mapResourceMetrics converts OTLP ResourceMetrics into a Batch. Gauge and
// Sum metrics are supported; data points of other types are counted as
// rejected, as are points whose timestamp deviates more than
// timestampLeeway from the current time (<= 0 disables that check).
func mapResourceMetrics(resourceMetrics []*metricspb.ResourceMetrics, timestampLeeway time.Duration) Batch {
	b := Batch{}
	// Metadata is deduplicated by (series hash, UTC day) within the
	// request — one row per day a series has points, never per point, so
	// a batch spanning midnight yields a row for each day and date-scoped
	// metadata reads cannot miss a series. Cross-request duplicates are
	// collapsed by ClickHouse's AggregatingMergeTree.
	meta := map[metaKey]*storage.MetadataRow{}

	now := time.Now()
	inWindow := func(timeNanos uint64) bool {
		if timestampLeeway <= 0 {
			return true
		}
		delta := now.Sub(nanosToTime(timeNanos))
		return delta >= -timestampLeeway && delta <= timestampLeeway
	}

	for _, rm := range resourceMetrics {
		svcName := serviceName(rm.GetResource())
		resAttrs := rm.GetResource().GetAttributes()
		resAttrsJSON := otlpattr.CanonicalJSONMap(resAttrs)

		for _, sm := range rm.GetScopeMetrics() {
			scope := sm.GetScope()
			scopeAttrsJSON := otlpattr.CanonicalJSONMap(scope.GetAttributes())

			for _, metric := range sm.GetMetrics() {
				sc := seriesContext{
					metric:         metric,
					svcName:        svcName,
					resAttrs:       resAttrs,
					resAttrsJSON:   resAttrsJSON,
					resSchemaUrl:   rm.GetSchemaUrl(),
					scope:          scope,
					scopeAttrsJSON: scopeAttrsJSON,
					scopeSchemaUrl: sm.GetSchemaUrl(),
				}

				switch data := metric.GetData().(type) {
				case *metricspb.Metric_Gauge:
					sc.metricType = storage.MetricTypeGauge
					for _, dp := range data.Gauge.GetDataPoints() {
						if !validUnixNano(dp.GetTimeUnixNano()) || !validStartUnixNano(dp.GetStartTimeUnixNano()) {
							b.Rejected.InvalidTimestamp++
							continue
						}
						if !inWindow(dp.GetTimeUnixNano()) {
							b.Rejected.OutsideTimeWindow++
							continue
						}
						if !mapDataPoint(&b.GaugePoints, meta, sc, dp, &b.Rejected) {
							continue
						}
					}
				case *metricspb.Metric_Sum:
					sc.metricType = storage.MetricTypeSum
					sc.sumAggregationTemporality = int32(data.Sum.GetAggregationTemporality())
					sc.sumIsMonotonic = data.Sum.GetIsMonotonic()
					for _, dp := range data.Sum.GetDataPoints() {
						if !validUnixNano(dp.GetTimeUnixNano()) || !validStartUnixNano(dp.GetStartTimeUnixNano()) {
							b.Rejected.InvalidTimestamp++
							continue
						}
						if !inWindow(dp.GetTimeUnixNano()) {
							b.Rejected.OutsideTimeWindow++
							continue
						}
						if !mapDataPoint(&b.SumPoints, meta, sc, dp, &b.Rejected) {
							continue
						}
					}
				case *metricspb.Metric_Histogram:
					b.Rejected.addUnsupported("histogram", len(data.Histogram.GetDataPoints()))
				case *metricspb.Metric_ExponentialHistogram:
					b.Rejected.addUnsupported("exponential_histogram", len(data.ExponentialHistogram.GetDataPoints()))
				case *metricspb.Metric_Summary:
					b.Rejected.addUnsupported("summary", len(data.Summary.GetDataPoints()))
				default:
					// A metric with no data carries no points; anything
					// else is a type this store does not know. Surface it
					// rather than dropping silently — counted as one point
					// since the shape is unknown.
					if data != nil {
						b.Rejected.addUnsupported("unknown", 1)
					}
				}
			}
		}
	}

	b.Metadata = make([]storage.MetadataRow, 0, len(meta))
	for _, row := range meta {
		b.Metadata = append(b.Metadata, *row)
	}
	return b
}

// seriesContext carries the per-metric fields shared by all its data points.
// Resource and scope attributes are kept in their raw OTLP form for typed
// hashing, alongside their canonical JSON form for storage.
type seriesContext struct {
	metric                    *metricspb.Metric
	metricType                storage.MetricType
	svcName                   string
	resAttrs                  []*commonpb.KeyValue
	resAttrsJSON              map[string]string
	resSchemaUrl              string
	scope                     *commonpb.InstrumentationScope
	scopeAttrsJSON            map[string]string
	scopeSchemaUrl            string
	sumAggregationTemporality int32
	sumIsMonotonic            bool
}

// metaKey identifies one metadata row within a batch: a series on a UTC
// day, mirroring the metadata table's per-day row identity.
type metaKey struct {
	hash uint64
	day  time.Time
}

// mapDataPoint appends a point row and upserts the series' metadata row
// for the point's UTC day.
func mapDataPoint(points *[]storage.NumberPointRow, meta map[metaKey]*storage.MetadataRow, sc seriesContext, dp *metricspb.NumberDataPoint, rejected *RejectionStats) bool {
	value, ok := numberDataPointValue(dp, rejected)
	if !ok {
		return false
	}

	hash := serieshash.Hash(serieshash.Identity{
		MetricName:             sc.metric.GetName(),
		MetricType:             string(sc.metricType),
		Unit:                   sc.metric.GetUnit(),
		AggregationTemporality: sc.sumAggregationTemporality,
		IsMonotonic:            sc.sumIsMonotonic,
		ResourceAttributes:     sc.resAttrs,
		ResourceSchemaURL:      sc.resSchemaUrl,
		ScopeName:              sc.scope.GetName(),
		ScopeVersion:           sc.scope.GetVersion(),
		ScopeAttributes:        sc.scope.GetAttributes(),
		ScopeSchemaURL:         sc.scopeSchemaUrl,
		Attributes:             dp.GetAttributes(),
	})

	timeUnix := nanosToTime(dp.GetTimeUnixNano())
	*points = append(*points, storage.NumberPointRow{
		MetricHash:    hash,
		StartTimeUnix: nanosToTime(dp.GetStartTimeUnixNano()),
		TimeUnix:      timeUnix,
		Value:         value,
		Flags:         dp.GetFlags(),
	})

	seenDate := storage.SeenDateOf(timeUnix)
	key := metaKey{hash: hash, day: seenDate}
	if row, ok := meta[key]; ok {
		if timeUnix.Before(row.FirstSeen) {
			row.FirstSeen = timeUnix
		}
		if timeUnix.After(row.LastSeen) {
			row.LastSeen = timeUnix
		}
		return true
	}
	meta[key] = &storage.MetadataRow{
		MetricHash:                hash,
		SeenDate:                  seenDate,
		MetricName:                sc.metric.GetName(),
		MetricType:                sc.metricType,
		ServiceName:               sc.svcName,
		FirstSeen:                 timeUnix,
		LastSeen:                  timeUnix,
		MetricDescription:         sc.metric.GetDescription(),
		MetricUnit:                sc.metric.GetUnit(),
		ResourceAttributes:        sc.resAttrsJSON,
		ResourceSchemaUrl:         sc.resSchemaUrl,
		ScopeName:                 sc.scope.GetName(),
		ScopeVersion:              sc.scope.GetVersion(),
		ScopeAttributes:           sc.scopeAttrsJSON,
		ScopeSchemaUrl:            sc.scopeSchemaUrl,
		Attributes:                otlpattr.CanonicalJSONMap(dp.GetAttributes()),
		SumAggregationTemporality: sc.sumAggregationTemporality,
		SumIsMonotonic:            sc.sumIsMonotonic,
	}
	return true
}

// serviceName extracts the service.name from resource attributes, returning "" if not found.
func serviceName(resource *resourcepb.Resource) string {
	if resource == nil {
		return ""
	}
	for _, attr := range resource.GetAttributes() {
		if attr.GetKey() == "service.name" {
			return attr.GetValue().GetStringValue()
		}
	}
	return ""
}

// nanosToTime converts a uint64 nanoseconds-since-epoch to time.Time.
func nanosToTime(nanos uint64) time.Time {
	return time.Unix(0, int64(nanos))
}

func validUnixNano(nanos uint64) bool {
	return nanos <= maxUnixNano
}

func validStartUnixNano(nanos uint64) bool {
	return nanos == 0 || validUnixNano(nanos)
}

// numberDataPointValue extracts the float64 value from a NumberDataPoint.
func numberDataPointValue(dp *metricspb.NumberDataPoint, rejected *RejectionStats) (float64, bool) {
	switch v := dp.GetValue().(type) {
	case *metricspb.NumberDataPoint_AsDouble:
		return v.AsDouble, true
	case *metricspb.NumberDataPoint_AsInt:
		if v.AsInt < -maxExactFloat64Int || v.AsInt > maxExactFloat64Int {
			rejected.UnsafeInteger++
			return 0, false
		}
		return float64(v.AsInt), true
	default:
		rejected.NoRecordedValue++
		return 0, false
	}
}

const maxExactFloat64Int int64 = 1 << 53

const maxUnixNano uint64 = 1<<63 - 1
