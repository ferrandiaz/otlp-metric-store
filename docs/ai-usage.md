# AI Usage and Ownership

This project was built with AI assistance, and I want to be transparent
about where that assistance was used and where the design ownership sits.

## My Work

I owned the system design, research direction, and final technical
decisions.

- I researched the split between a metadata table and per-type value
  tables, and how that design should be evaluated in ClickHouse.
- I defined the expected read path: resolve series through metadata, use
  the resulting hashes to prune value-table reads, and verify the behavior
  with `EXPLAIN indexes = 1` rather than relying only on intuition.
- I researched and documented the scaling path for higher load: a
  queue-decoupled receiver/writer pipeline with durable buffering,
  partitioning by `MetricHash`, larger writer-side batches, and offset
  commits after ClickHouse success.
- I tested two write-path approaches: local application buffering and
  ClickHouse asynchronous inserts. I chose async inserts for this version
  because `wait_for_async_insert=1` gives a simple request-level durability
  contract while still allowing ClickHouse to coalesce small inserts into
  larger parts.
- I researched the possible use of ClickHouse dictionaries and documented
  where they help: post-pruning enrichment, not broad point-table filtering.
- I made the final calls on the trade-offs, scope cuts, and correctness
  requirements that are documented in the README and design notes.

## AI-Assisted Work

I used AI tools as an implementation and review assistant.

- AI helped draft and iterate on Go code, tests, documentation, and
  comments.
- AI helped generate edge-case tests and self-review prompts to look for
  correctness, operability, and documentation gaps.
- AI helped perform self-assessment and bug-hunting passes over the code.
- AI output was reviewed, edited, and tested before being kept. The final
  design choices and accepted code are my responsibility.

In short: AI accelerated development and review, but the architecture,
trade-off analysis, experiments, and final decisions were mine.
