# Scaling Ingestion

Today an OTLP request is coupled to a waited ClickHouse write. The next
step for scale is an async pipeline: split ingestion into two stages
connected by a durable, partitioned stream.

```
Today — one service, request-coupled writes:

  exporters ──OTLP/gRPC──► otlp-metric-store ──waited async inserts──► ClickHouse

Next — queue-decoupled pipeline:

  exporters · collectors
            │  OTLP/gRPC
            ▼
  ┌────────────────────┐
  │      Receiver      │  stateless — scales with gRPC/parse load
  │ validate · reject  │
  │ hash · map to rows │
  └─────────┬──────────┘
            │  publish mapped rows (versioned encoding);
            │  ACK the OTLP request once the stream acks
            ▼
  ┌─────────────────────────────────────┐
  │ Stream — Kafka / Redpanda / Kinesis │  durable · replayable · absorbs bursts
  │ topic partitioned by MetricHash     │
  └─────────┬───────────────────────────┘
            │  consume
            ▼
  ┌────────────────────┐
  │       Writer       │  consumer group — scales with partitions
  │ buffer rows per    │
  │ table; flush at    │
  │ N rows / T secs    │
  └─────────┬──────────┘
            │  large synchronous batch inserts;
            │  commit offsets only after success
            ▼
  ┌────────────────────┐
  │     ClickHouse     │
  │ metadata + value   │
  │ tables             │
  └────────────────────┘
```

## Pipeline

1. **Receiver** — terminates OTLP/gRPC and does exactly what
   `internal/ingest` does today (validate, reject, hash, map to metadata +
   point rows), then publishes the mapped rows to a topic partitioned by
   `MetricHash`, and ACKs the OTLP request once the stream acknowledges
   the write. Stateless, scales on parse/gRPC throughput.
2. **Writer** — a consumer group that accumulates rows per table and
   flushes plain synchronous batch inserts on a size-or-age threshold
   (e.g. 100k rows or 1s, whichever trips first). ClickHouse then always
   sees few, large, well-shaped inserts no matter how bursty the exporter
   fan-in is, which is where batch inserts perform best; `async_insert`
   becomes unnecessary on this path. Offsets are committed only after the
   insert succeeds, keeping at-least-once end to end.

## What It Buys

- The stream absorbs bursts; ClickHouse ingests at a controlled rate with
  optimal part sizes and lower merge pressure.
- ClickHouse restarts and maintenance pause consumption instead of
  failing client requests; replay comes free from consumer offsets.
- Receivers and writers scale independently (gRPC/CPU vs. topic
  partitions), and partitioning by `MetricHash` preserves per-series time
  order while pinning each series to one writer.
- A concrete path to fixing retry duplication: batches cut on
  partition/offset boundaries are byte-identical when retried, so
  ClickHouse insert deduplication can drop them (effectively-once writes).

## Costs

The trade-offs are higher end-to-end visibility latency (queue hop plus
batch window), an OTLP ACK that weakens from "queryable in ClickHouse" to
"durably queued", a topic payload that needs a versioned encoding for the
mapped rows, and one more distributed system to operate. The current
design is the right simplicity until ingest volume or availability
requirements force the split.
