# ClickHouse Metrics Design

This service stores OpenTelemetry metrics in ClickHouse using a
hash-keyed metadata lookup table plus thin per-type value tables. It
follows the design [Dash0 described for their ClickHouse metrics
storage](https://clickhouse.com/blog/building-an-observability-solution-with-clickhouse-at-dash0):
metadata lives once per series/day, while gauge and sum samples reference
that metadata through `MetricHash`.

## Tables

- **`otel_metrics_metadata`** — one row per metric *series identity* per
  **UTC day**, keyed by `MetricHash`. Uses `AggregatingMergeTree` so
  repeated observations of the same `(SeenDate, MetricName, MetricHash)`
  collapse at merge time (`min` FirstSeen, `max` LastSeen, `anyLast` for
  the descriptive columns). Partitioned by month, sorted by
  `(SeenDate, MetricName, MetricHash)`.
- **`otel_metrics_gauge` / `otel_metrics_sum`** — value tables storing only
  `(MetricHash, StartTimeUnix, TimeUnix, Value, Flags)`, partitioned by day
  and sorted by `(MetricHash, TimeUnix)`.

The layout is built around the expected query shape: **a time window plus
a metric name**, returning decorated data points. The metadata sorting key
leads with `(SeenDate, MetricName)`, so "which series with this name
existed in this window" is a primary-key prefix scan; the hashes it yields
then drive the value tables' hash-leading primary index, reading each
series' points as one contiguous indexed range. Per-day metadata rows are
what keep that first lookup date-scoped, and the mapper guarantees every
UTC day with points has its row, even when one export batch straddles
midnight.

A time-window-only query (no name, so no hashes) prunes at the daily
partition level, assisted by a `TimeUnix` minmax skip index, and scans the
matching days: the honest limit of a hash-leading sort key. If unscoped
time-window scans across *all* series ever become a first-class pattern,
the escape hatch is a projection (or separate table) ordered time-first.
`TestHashScopedReadPrunesValueTable` pins both behaviours down with
`EXPLAIN indexes = 1`: day-partition pruning for time-only reads, deep
granule pruning for hash-scoped ones.

## Series Hash

`internal/serieshash` computes a stable `UInt64` (xxhash) over the fields
the OpenTelemetry metrics data model treats as identifying for a stream:

1. metric name
2. data point type (gauge, sum, ...)
3. unit
4. aggregation temporality and monotonicity (for sums)
5. resource attributes
6. resource schema URL
7. scope name, version and attributes
8. scope schema URL
9. datapoint attributes

`Description` is display metadata and deliberately excluded; service name
is not a separate input (it is one of the resource attributes, though it
is still extracted into its own metadata column for querying). Attribute
values are hashed **with their OTLP types** through a type-tagged,
length-prefixed, key-sorted encoding: integer `1` and string `"1"`,
`true` and `"true"`, a Gauge and a Sum named alike — none of these alias
(see `hash_test.go`). A 64-bit hash keeps the join key compact for
ClickHouse's primary index; swap to SHA-256 if cross-language parity with
an existing pipeline is required.

## Reading

The canonical read — time window + metric name → decorated data points:

```sql
WITH series AS (
    SELECT MetricHash,
           anyLast(ServiceName) AS ServiceName,
           anyLast(MetricUnit)  AS MetricUnit,
           anyLast(Attributes)  AS Attributes
    FROM otel_metrics_metadata
    WHERE MetricName = 'cpu.utilization'
      AND SeenDate BETWEEN toDate(now() - INTERVAL 1 HOUR) AND toDate(now())
    GROUP BY MetricHash
)
SELECT g.TimeUnix, g.Value, s.ServiceName, s.MetricUnit, s.Attributes
FROM otel_metrics_gauge AS g
INNER JOIN series AS s ON g.MetricHash = s.MetricHash
WHERE g.MetricHash IN (SELECT MetricHash FROM series)
  AND g.TimeUnix BETWEEN now() - INTERVAL 1 HOUR AND now()
  AND bitAnd(g.Flags, 1) = 0
```

Three parts matter:

- The `SeenDate` filter keeps the metadata scan on its
  `(SeenDate, MetricName, ...)` primary key.
- The `GROUP BY MetricHash` collapses per-day rows (and any unmerged
  duplicates — merges are asynchronous) into one row per series, so the
  join decorates each point exactly once. Joining the raw metadata table
  by hash alone would fan out for long-lived series;
  `TestDecoratedQueryAcrossDaysDoesNotFanOut` guards this.
- The `IN` predicate hands the hashes to the value table's
  `(MetricHash, TimeUnix)` primary index; the join by itself would not
  prune the point scan.
- The `Flags` filter keeps staleness/no-recorded-value markers out of raw
  value calculations. The ingester rejects number points with no value
  oneof, but the filter is still the right shape for defensive queries.

## Optional Dictionary Enrichment

A ClickHouse dictionary can speed up metadata lookup by `MetricHash`, but
only after the value table has already been narrowed by hash and time. It
should not replace the metadata-table lookup that finds matching hashes:
`dictGet(...)` in a broad `WHERE` clause becomes per-row dictionary work
while scanning candidate points, and it does not behave like an indexed
table predicate.

If decorated reads need lower join overhead, start with a narrow
dictionary of hot display/grouping fields rather than copying every
attribute map:

```sql
CREATE DICTIONARY metric_meta_by_hash
(
    MetricHash UInt64,
    MetricName String,
    MetricUnit String,
    MetricType String,
    ServiceName String,
    FirstSeen DateTime64(9),
    LastSeen DateTime64(9)
)
PRIMARY KEY MetricHash
SOURCE(CLICKHOUSE(QUERY '
    SELECT
        MetricHash,
        anyLast(MetricName) AS MetricName,
        anyLast(MetricUnit) AS MetricUnit,
        anyLast(MetricType) AS MetricType,
        anyLast(ServiceName) AS ServiceName,
        min(FirstSeen) AS FirstSeen,
        max(LastSeen) AS LastSeen
    FROM otel_metrics_metadata
    GROUP BY MetricHash
'))
LIFETIME(MIN 60 MAX 300)
LAYOUT(HASHED_ARRAY());
```

The preferred shape still uses the metadata table to reduce the search to
hashes, then uses the dictionary only to decorate surviving points:

```sql
WITH
    now() - INTERVAL 1 HOUR AS start_ts,
    now() AS end_ts
SELECT
    g.TimeUnix,
    g.Value,
    dictGet('metric_meta_by_hash', 'MetricName', g.MetricHash) AS MetricName,
    dictGet('metric_meta_by_hash', 'MetricUnit', g.MetricHash) AS MetricUnit,
    dictGet('metric_meta_by_hash', 'ServiceName', g.MetricHash) AS ServiceName
FROM otel_metrics_gauge AS g
WHERE g.MetricHash IN
(
    SELECT MetricHash
    FROM otel_metrics_metadata
    WHERE MetricName = 'cpu.utilization'
      AND SeenDate BETWEEN toDate(start_ts) AND toDate(end_ts)
      AND FirstSeen <= end_ts
      AND LastSeen >= start_ts
    GROUP BY MetricHash
)
AND g.TimeUnix BETWEEN start_ts AND end_ts;
```

Avoid using the dictionary as the main filter for large point scans:

```sql
SELECT TimeUnix, Value
FROM otel_metrics_gauge
WHERE dictGet('metric_meta_by_hash', 'MetricName', MetricHash) = 'cpu.utilization'
  AND TimeUnix BETWEEN now() - INTERVAL 1 HOUR AND now();
```

That query asks ClickHouse to perform dictionary lookups while scanning
the value table and loses the pruning behavior the hash-first layout is
built around. Watch `system.dictionaries` for memory footprint before
adding more attributes or switching layouts.

## Typed Attributes

Attributes are stored as `Map(String, String)` whose values are
**canonical JSON** (`internal/otlpattr`): string `"web"` is stored as
`"web"` (with quotes), integer 1 as `1`, double 1 as `1.0`, booleans bare,
arrays and nested maps as JSON structures with sorted keys. OTLP value
types survive storage instead of collapsing into display strings.

Two documented ambiguities remain in this display encoding (never in the
identity hash, which is type-tagged): bytes values are stored as base64
JSON strings, indistinguishable from a string holding the same text,
matching OTLP/JSON; non-finite doubles become the JSON strings
`"NaN"`/`"Infinity"`/`"-Infinity"`.

## Future Attribute Filtering

This submission intentionally does not make arbitrary attribute filtering
the primary access path. The optimized read shape starts from metric name
and time, resolves `MetricHash` values through metadata, and uses those
hashes to prune the value table. Filtering directly by resource, scope, or
datapoint attributes would currently scan the matching metadata range and
evaluate the `Map(String, String)` values there.

If attribute-based discovery became a first-class read pattern, the next
metadata-table improvements would be ClickHouse data skipping indexes over
attribute maps. ClickHouse documents these as
[data skipping indexes](https://clickhouse.com/docs/optimize/skipping-indexes);
the Bloom-filter family can be applied to maps by indexing `mapKeys(...)`
or `mapValues(...)`, and `Map` columns expose `keys`/`values` subcolumns
for those functions
([Map docs](https://clickhouse.com/docs/sql-reference/data-types/map)), for
example:

```sql
ALTER TABLE otel_metrics_metadata
    ADD INDEX idx_resource_attr_keys mapKeys(ResourceAttributes)
    TYPE bloom_filter(0.01) GRANULARITY 4;

ALTER TABLE otel_metrics_metadata
    ADD INDEX idx_datapoint_attr_values mapValues(Attributes)
    TYPE bloom_filter(0.01) GRANULARITY 4;
```

Those indexes would help queries such as "which series have this resource
attribute key?" or "which series contain this canonical attribute value?"
skip metadata granules that definitely cannot match. They are not
secondary indexes: Bloom filters may produce false positives, and a match
in one granule still requires reading and evaluating that granule. Every
candidate predicate shape should be checked with `EXPLAIN indexes = 1`
before keeping the index.

For very common filters, materialized columns are still the simpler and
stronger option: promote fields like `deployment.environment`,
`k8s.namespace.name`, or `service.instance.id` out of the map and include
them in the metadata sort key, a projection, or a separate lookup table.
For broad arbitrary attribute search at much higher scale, a dedicated
inverted metadata index table would be the larger follow-up.

## Behaviour Notes

- **Insert batching is delegated to ClickHouse asynchronous inserts**,
  pinned on the connection (`async_insert=1`, `wait_for_async_insert=1`,
  busy timeout raised to 1s). The server buffers rows across insert
  queries and writes them as large parts, and every gRPC request is
  acknowledged only after its rows are written into the target table.
  A process crash on either side cannot lose acknowledged data, though
  host-level power loss still can; add `fsync_after_insert` or replication
  if that matters. Evaluated a client-side buffer instead (ClickHouse's
  docs prefer client-side batching when you control the writer);
  server-side batching won because it gets those ACK semantics with no
  custom concurrency code, surfaces flush errors on the failing request,
  and keeps batch quality if the ingester scales horizontally. The
  trade-off is ingest latency: a waited insert can block up to the 1s
  busy timeout per table. Metadata is written first, then gauge and sum
  point tables are written in parallel, so the worst case for a request
  touching all three tables is roughly ~2s, comfortably inside OTLP
  exporters' default 10s timeout.
- Metadata is written with every request (deduplicated within a request by
  series hash and UTC day); the metadata table's `AggregatingMergeTree`
  collapses cross-request duplicates at merge time, which keeps
  `FirstSeen`/`LastSeen` accurate for querying. At low metric cardinality
  this write amplification is cheap; an application-level seen-series
  cache that skips rewrites is the known optimization if cardinality ever
  grows, at the cost of `LastSeen` freshness.
- Data points with invalid timestamps, no recorded numeric value, integer
  values outside the exactly representable Float64 range, timestamps
  further than `-timestampLeeway` from server time when that optional
  guard is enabled, and data points of unsupported metric types are
  rejected and reported in the OTLP `PartialSuccess` response, logged, and
  counted in the `otlp_metric_store.datapoints.dropped` metric. The
  default `-timestampLeeway=0` accepts delayed collector replay/backfill;
  set a positive value when freshness is more important than backfill.
- Storage failures return gRPC `Unavailable` so OTLP clients retry;
  retried requests can duplicate value-table points (at-least-once).
  The dedup fix rides on the queue-decoupled pipeline in
  [Scaling Ingestion](scaling-ingestion.md): deterministic batches make
  ClickHouse insert deduplication effective.
