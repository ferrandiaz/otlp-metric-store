package storage

import "fmt"

// The schema follows the design Dash0 described for their ClickHouse
// metrics storage (see docs/clickhouse-design.md for the reference): a
// per-day metadata lookup table plus thin per-type value tables joined on
// a series hash.

// pointTables maps each supported metric type to its value table.
var pointTables = map[MetricType]string{
	MetricTypeGauge: "otel_metrics_gauge",
	MetricTypeSum:   "otel_metrics_sum",
}

// The metadata table holds one row per metric series identity per UTC day,
// keyed by MetricHash (see internal/serieshash). AggregatingMergeTree
// collapses repeated observations of the same (day, name, hash) at merge
// time (min FirstSeen, max LastSeen, anyLast for descriptive columns).
// anyLast columns are pure functions of the series hash except
// MetricDescription, which is display text and deliberately excluded from
// the hash.
//
// The sorting key leads with (SeenDate, MetricName) because that is the
// read entry point: "which series with this name existed in this time
// window" is a primary-key prefix scan, and the resulting hashes drive an
// indexed lookup on the value tables. Per-day rows mean a hash matches one
// metadata row per day it was alive, so readers must scope the metadata by
// SeenDate and collapse with GROUP BY MetricHash (or FINAL) before joining
// — never join the raw table by hash alone. See docs/clickhouse-design.md
// for the canonical query.
const createMetadataTableSQL = `
CREATE TABLE IF NOT EXISTS otel_metrics_metadata (
    SeenDate Date CODEC(Delta, LZ4),
    MetricName LowCardinality(String) CODEC(LZ4),
    MetricHash UInt64 CODEC(LZ4),
    MetricType LowCardinality(String) CODEC(LZ4),
    ServiceName LowCardinality(String) CODEC(LZ4),
    FirstSeen SimpleAggregateFunction(min, DateTime64(9)) CODEC(LZ4),
    LastSeen SimpleAggregateFunction(max, DateTime64(9)) CODEC(LZ4),
    MetricDescription SimpleAggregateFunction(anyLast, String) CODEC(LZ4),
    MetricUnit SimpleAggregateFunction(anyLast, String) CODEC(LZ4),
    ResourceAttributes SimpleAggregateFunction(anyLast, Map(String, String)) CODEC(LZ4),
    ResourceSchemaUrl SimpleAggregateFunction(anyLast, String) CODEC(LZ4),
    ScopeName SimpleAggregateFunction(anyLast, String) CODEC(LZ4),
    ScopeVersion SimpleAggregateFunction(anyLast, String) CODEC(LZ4),
    ScopeAttributes SimpleAggregateFunction(anyLast, Map(String, String)) CODEC(LZ4),
    ScopeSchemaUrl SimpleAggregateFunction(anyLast, String) CODEC(LZ4),
    Attributes SimpleAggregateFunction(anyLast, Map(String, String)) CODEC(LZ4),
    SumAggregationTemporality SimpleAggregateFunction(anyLast, Int32) CODEC(LZ4),
    SumIsMonotonic SimpleAggregateFunction(anyLast, Bool) CODEC(LZ4)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(SeenDate)
ORDER BY (SeenDate, MetricName, MetricHash)
SETTINGS index_granularity = 8192;
`

// numberPointTableDDL renders the DDL for a numeric point table; all number
// point tables (gauge, sum) share the same shape. Value tables store only
// the time series points; everything descriptive lives in the metadata
// table, reachable through MetricHash.
//
// ORDER BY (MetricHash, TimeUnix) keeps a series' points contiguous on
// disk: the expected query shape is "time window + metric name", which
// resolves hashes through the metadata table first and then reads each
// series here as one indexed range (MetricHash IN (...) AND TimeUnix
// BETWEEN ...). A time-only query — no name, no hashes — prunes at the
// daily-partition level and scans the matching days.
func numberPointTableDDL(table string) string {
	return fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
    MetricHash UInt64 CODEC(LZ4),
    StartTimeUnix DateTime64(9) CODEC(Delta, LZ4),
    TimeUnix DateTime64(9) CODEC(Delta, LZ4),
    Value Float64 CODEC(Gorilla, ZSTD(1)),
    Flags UInt32 CODEC(LZ4),
    INDEX idx_time TimeUnix TYPE minmax GRANULARITY 1
) ENGINE = MergeTree()
PARTITION BY toDate(TimeUnix)
ORDER BY (MetricHash, TimeUnix)
SETTINGS index_granularity = 8192;
`, table)
}
