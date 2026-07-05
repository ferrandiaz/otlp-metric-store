# otlp-metric-store

A backend service that receives OpenTelemetry metrics over OTLP/gRPC and
stores them in ClickHouse using a **hash-keyed metadata lookup table** plus
thin per-type value tables.

## Design

The stock approach of denormalizing metric metadata onto every data point
repeats `MetricName`/`Description`/`Unit` and all resource/scope/datapoint
attributes on every row. Instead, this service splits storage in two,
following the design [Dash0 described for their ClickHouse metrics
storage](https://clickhouse.com/blog/building-an-observability-solution-with-clickhouse-at-dash0):

- **`otel_metrics_metadata`** — one row per metric *series identity* per
  **UTC day**, keyed by `MetricHash`.
- **`otel_metrics_gauge` / `otel_metrics_sum`** — value tables storing only
  `(MetricHash, StartTimeUnix, TimeUnix, Value, Flags)`, partitioned by day
  and sorted by `(TimeUnix, MetricHash)`.

The layout optimizes the only mandatory query predicate — a time window —
while keeping `MetricHash` as the compact reference back to metadata for
decorated reads. The deep schema notes, series-hash contract, reference
queries, dictionary-enrichment guidance, and ingestion caveats live in
[docs/clickhouse-design.md](docs/clickhouse-design.md).

I used AI assistance during development and documented that transparently
in [docs/ai-usage.md](docs/ai-usage.md).

## Layout

```
cmd/server/          entrypoint (flags/env, ClickHouse retry, graceful stop)
cmd/sendmetrics/     smoke-test OTLP client
internal/serieshash/ series identity hashing (TDD'd)
internal/ingest/     gRPC MetricsService + OTLP → row mapping
internal/storage/    ClickHouse client, schema DDL, row types
internal/otelsetup/  OTel SDK bootstrap for the app's own signals
```

## Running

```shell
# Full stack: ClickHouse + server
make up

# Send smoke-test metrics (2 services, 16 series)
make smoke

# Inspect
docker compose exec clickhouse clickhouse-client --password otlp \
  --query "SELECT * FROM otel_metrics_metadata FINAL FORMAT Vertical"

# Tear down (drops the data volume)
make down
```

The server listens on `localhost:4317` (standard OTLP/gRPC port), so any
OTLP exporter or collector can point at it.

Configuration is via flags or env vars: `LISTEN_ADDR`, `CLICKHOUSE_ADDR`,
`CLICKHOUSE_DATABASE`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`.
Additional flags control receive size, timestamp leeway, concurrent
request limit, and shutdown timeout.

## Tests

```shell
make test              # unit tests with -race
make test-integration  # testcontainers-based, needs Docker
make test-all
```

Integration tests share one ClickHouse container (started once per run);
each test creates its own temporary database and drops it on cleanup, so
runs are isolated, fast, and leave nothing behind.

## Behaviour notes

- ClickHouse async inserts are enabled with `wait_for_async_insert=1`, so
  requests are acknowledged after ClickHouse accepts the rows.
- Metadata is written with every request and collapsed by
  `AggregatingMergeTree`; this keeps `LastSeen` fresh but adds write
  amplification at high cardinality.
- Invalid numeric points, data points of unsupported metric types, and
  data points outside `-timestampLeeway` when that optional guard is
  enabled are rejected and reported in the OTLP `PartialSuccess` response,
  logged, and counted in the `otlp_metric_store.datapoints.dropped`
  metric. The default `-timestampLeeway=0` accepts collector replay and
  backfill.
- Storage failures return gRPC `Unavailable` so OTLP clients retry;
  retried requests can duplicate value-table points (at-least-once).
- ClickHouse write failures are logged and counted.

See [docs/clickhouse-design.md](docs/clickhouse-design.md) for the full
ClickHouse behaviour notes.

## Status / next steps

Gauge and sum are ingested end to end. The highest-impact next step is a
queue-decoupled receiver/writer pipeline; see
[docs/scaling-ingestion.md](docs/scaling-ingestion.md).

Histogram / exponential histogram / summary value tables, exemplar
storage, TTL/retention policy, rate limiting and decoded-payload limits,
write-latency metrics, and a CI workflow.
