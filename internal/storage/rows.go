package storage

import (
	"context"
	"time"
)

// MetricType tags rows with the OTLP metric type they belong to.
type MetricType string

const (
	MetricTypeGauge MetricType = "gauge"
	MetricTypeSum   MetricType = "sum"
)

// MetadataRow is one observation of a metric series identity on one UTC
// day, destined for the otel_metrics_metadata lookup table. Rows with the
// same (SeenDate, MetricName, MetricHash) are collapsed by the
// AggregatingMergeTree engine (min FirstSeen, max LastSeen, anyLast for
// the descriptive columns). Attribute map values are canonical JSON (see
// internal/otlpattr), preserving OTLP value types.
type MetadataRow struct {
	MetricHash                uint64
	SeenDate                  time.Time
	MetricName                string
	MetricType                MetricType
	ServiceName               string
	FirstSeen                 time.Time
	LastSeen                  time.Time
	MetricDescription         string
	MetricUnit                string
	ResourceAttributes        map[string]string
	ResourceSchemaUrl         string
	ScopeName                 string
	ScopeVersion              string
	ScopeAttributes           map[string]string
	ScopeSchemaUrl            string
	Attributes                map[string]string
	SumAggregationTemporality int32
	SumIsMonotonic            bool
}

// SeenDateOf returns the metadata SeenDate for a point observed at t: its
// UTC calendar day. Normalizing here keeps the stored Date — and the
// per-day metadata row identity — independent of the ingester's timezone.
func SeenDateOf(t time.Time) time.Time {
	year, month, day := t.UTC().Date()
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
}

// NumberPointRow is a single numeric data point (gauge or sum) referencing
// its series metadata via MetricHash.
type NumberPointRow struct {
	MetricHash    uint64
	StartTimeUnix time.Time
	TimeUnix      time.Time
	Value         float64
	Flags         uint32
}

// WriteBatch is one storage write: series metadata plus the data points
// referencing it, grouped by metric type.
type WriteBatch struct {
	Metadata []MetadataRow
	Points   map[MetricType][]NumberPointRow
}

// MetricsStore persists mapped metric batches.
type MetricsStore interface {
	// InsertBatch writes one batch: metadata rows first — so data points
	// never reference a series the lookup table does not know about —
	// then the point tables. Implementations must tolerate duplicate
	// metadata rows for the same series; the metadata table's aggregating
	// engine collapses them at merge time.
	InsertBatch(ctx context.Context, batch WriteBatch) error
}
