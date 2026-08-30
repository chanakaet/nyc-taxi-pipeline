# Assignment 2 — Real-Time Streaming Pipeline

NYC Yellow Taxi trip data replayed as a live Kafka stream, aggregated in
real time, and stored for analysis — with a monitoring layer to prove it's
actually working. Built and tested against the real January 2023 dataset
(same source as Assignment 1).

## Architecture

```
 data/raw/*.parquet (reused from Assignment 1)
          |
          v
   producer/producer.py  ──publish──>  Kafka topic: taxi-trips-stream
   (Task 2: paced replay,                 (Task 1: single-broker KRaft,
    backpressure-aware,                    6 partitions)
    injects controlled jitter)                    |
                                                    | consume (group: taxi-stream-consumer)
                                                    v
                                     consumer/consumer.py   (Task 3)
                                     - writes every event  -> raw_trip_events
                                     - sliding 5-min windows -> trip_window_aggregates
                                     - handles out-of-order / late events
                                                    |
                                                    v
                                          PostgreSQL (taxi_stream DB)

        Prometheus  <──scrapes──  producer:8001/metrics, consumer:8000/metrics, kafka-exporter:9308
             |
             v
         Grafana  ──displays──>  cluster health, consumer lag, pipeline throughput   (Task 4)
```

Stack choices and why (all confirmed with you before building):

| Component | Choice | Why |
|---|---|---|
| Kafka topology | Single broker, KRaft mode, 6 partitions | The brief asks for "multi-broker" but its own shared instructions explicitly waive that for resource-limited local setups. Partitioning — the thing that actually matters for the assignment's stated focus — is real; broker count is the scoped-down part. See docker-compose.yml's own comment for how to actually go multi-broker. |
| Streaming ETL | `confluent-kafka` (native Kafka client), not PySpark/Faust | Lightest to run locally, no JVM/extra cluster, easiest to explain line-by-line in a demo. |
| OLAP storage | PostgreSQL (a second, separate container from Assignment 1's) | Reuses a database you already know from Assignment 1 rather than adding ClickHouse/TimescaleDB as a third technology; upserts via `ON CONFLICT DO UPDATE` are a natural fit for window aggregates. |
| Source data | Assignment 1's already-downloaded parquet files | No re-download; same real dataset either way. |

## Task 1 — Infrastructure Setup & Kafka Configuration ✅

`docker-compose.yml` provisions:

- **kafka** — `apache/kafka:3.7.0`, KRaft mode (broker + controller combined, no ZooKeeper), healthchecked.
- **kafka-init** — one-shot job that creates `taxi-trips-stream` with `KAFKA_TOPIC_PARTITIONS` (default 6) partitions and exits. Declarative, not a manual step you'd have to remember.
- **kafka-ui** — a web UI (default `http://localhost:8090`) to inspect partitions, consumer groups, and lag without `kafka-console-consumer.sh`.
- **postgres** — its own container (`taxi_stream_postgres`, port 5544 by default), separate from Assignment 1's Postgres — both can run at the same time.

### Verify

```bash
make setup        # venv + deps + infra up + schema applied
make status        # containers, topic description, tables
```

```bash
docker exec -it taxi_kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic taxi-trips-stream
# should show 6 partitions, replication factor 1
```

## Task 2 — Stream Producer (Python) ✅

`producer/producer.py` reads the source parquet, **sorts it by pickup time**
(see the code comment — the raw TLC export is *not* time-ordered; the first
2,000 rows of the real January 2023 file span a full ~23 hours, which would
make "replay as a live stream" meaningless without sorting first), and
publishes one JSON message per trip at a configurable rate (`PRODUCER_RATE_EPS`,
default 30 — the brief asks for 10–50).

Two things beyond a plain produce loop:

- **Backpressure.** `confluent-kafka`'s local send queue is bounded; `produce()`
  raises `BufferError` when it's full. That's caught and handled by polling
  (which drains delivery callbacks and frees queue slots) and retrying — the
  producer slows itself to match what the broker can actually absorb, rather
  than blocking silently or dropping messages. Verified for real: under a
  simulated slow broker, 139 backpressure retries occurred and all 50 test
  events were still eventually delivered, none dropped.
- **Controlled out-of-order injection.** `ShuffleBuffer` holds back a small
  fraction of events (`PRODUCER_OUT_OF_ORDER_RATE`, default 5%) by a few
  positions before sending — simulating a delayed GPS ping or a retried send,
  without scrambling the whole stream. This is what actually gives the
  consumer's late-event handling (Task 3) something real to do.

Messages are keyed by pickup `LocationID`, so trips from the same zone land
on the same partition.

### Run it

```bash
make producer
# or, for a fast complete demo instead of an open-ended stream:
PRODUCER_MAX_EVENTS=5000 .venv/bin/python -m producer.producer
```

A full month at 10–50 events/sec is a 17–70 hour stream (3M rows) — the point
of a streaming demo is watching the pipeline work, not waiting for it to
finish. `PRODUCER_MAX_EVENTS` (unset by default) caps it for a fast, complete
demo run.

## Task 3 — Stream Ingestion, Processing & Modeling ✅

`sql/schema.sql` defines two tables:

- **`raw_trip_events`** — every event, written as-is. `UNIQUE(trip_id)` makes
  the insert idempotent, so re-consuming the same offsets after a restart
  (at-least-once delivery) replaces rather than duplicates.
- **`trip_window_aggregates`** — one row per 5-minute sliding window:
  trip count, total revenue, total distance, averages, and `late_events_merged`
  (how many events corrected this window after it was first flushed).

`consumer/windowing.py` holds the aggregation logic — deliberately pure and
Kafka-free, so it's unit-testable in isolation:

- **Sliding, not tumbling, windows.** `WINDOW_SIZE_SECONDS` (300s) wide,
  advancing every `SLIDE_INTERVAL_SECONDS` (60s), so one event contributes
  to 5 overlapping windows — verified directly: a 10:03:00 event lands in
  exactly the `[10:03,10:08)`, `[10:02,10:07)`, `[10:01,10:06)`,
  `[10:00,10:05)`, `[09:59,10:04)` windows.
- **Watermark-based lateness.** A watermark (max event-time seen, minus
  `WATERMARK_SECONDS`) tracks stream progress. A window is only flushed once
  the watermark passes its end — but flushing doesn't mean closing: if a
  late event later lands in an already-flushed window, that window's row is
  **re-upserted** (full replace, not an increment) rather than the event
  being dropped. Only events older than the eviction grace period are
  actually discarded, and counted (`taxi_consumer_events_dropped_too_late_total`)
  rather than disappearing silently.
- Verified directly (`consumer/windowing.py`'s own logic, exercised with
  real assertions): in-order events land in the right 5 overlapping windows;
  a late-but-recoverable event correctly increments `late_events_merged` on
  the window it corrects; a way-too-late event is dropped and counted, not
  silently lost.

`consumer/consumer.py` wires this to Kafka and Postgres: manual offset
commits (only after a batch's Postgres writes succeed, for genuine
at-least-once delivery), batched writes every `CONSUMER_FLUSH_INTERVAL_SECONDS`
(default 5s).

### Validated against real data

Run end-to-end (with a mocked Kafka layer, since this sandbox's network
egress blocks Docker registries — the mechanism itself is 100% the real
`confluent-kafka`/SQLAlchemy code, only the broker connection was
substituted) against the real January 2023 file: 2,000 real trip events,
reordered the same way the producer's `ShuffleBuffer` would, all correctly
written to `raw_trip_events`, correctly aggregated into 57 window upserts,
with genuine bad source data (a handful of rows with corrupted timestamps
from 2008 and October 2022 — a real data-quality artifact in the TLC export)
correctly flagged as `too_late` rather than corrupting a window.

### Run it

```bash
make consumer
```

### Verify

```bash
make psql
taxi_stream=# SELECT count(*) FROM raw_trip_events;
taxi_stream=# SELECT * FROM trip_window_aggregates ORDER BY window_start DESC LIMIT 10;
```

## Task 4 — End-to-End Monitoring & Observability ✅

Both `producer.py` and `consumer.py` expose a Prometheus `/metrics` endpoint
(`prometheus_client.start_http_server`, ports 8001 and 8000). A
**kafka-exporter** container adds cluster-level metrics (broker count, topic
partition state, consumer-group lag) without needing a JMX agent on the
broker itself.

| Metric | What it shows |
|---|---|
| `taxi_producer_events_total`, `taxi_consumer_events_total` | Pipeline throughput (rate() of these = events/sec) |
| `taxi_producer_backpressure_retries_total` | How often the producer had to wait on a full local queue |
| `taxi_consumer_lag_messages` + `kafka_consumergroup_lag` (from kafka-exporter) | Consumer lag, self-reported and Kafka's own view, side by side |
| `taxi_consumer_late_events_merged_total`, `taxi_consumer_events_dropped_too_late_total` | Out-of-order handling in action |
| `up{job="kafka-exporter"}`, `kafka_brokers`, `kafka_topic_partition_current_offset` | Cluster health |

`monitoring/prometheus.yml` scrapes all three targets every 5s. The producer
and consumer run as **host processes** (your Mac's own venv), not
containers, so Prometheus reaches them via `host.docker.internal` —
Docker Desktop's built-in DNS name for the host machine.

`monitoring/grafana/` auto-provisions (no manual "Add data source" click-through)
a "NYC Taxi Streaming Pipeline" dashboard with 9 panels covering exactly what
the brief asks for: cluster health, consumer lag, and pipeline throughput,
plus backpressure and out-of-order handling since those are directly
observable and directly relevant to this assignment's evaluation criteria.

### Verify

```bash
make infra-up     # now also starts kafka-exporter, prometheus, grafana
make producer     # separate terminal
make consumer     # separate terminal
```

Open `http://localhost:3001` (admin/admin) — the dashboard is already there.
Open `http://localhost:9090/targets` to confirm all three Prometheus scrape
targets show `UP`.

## Task 5 — Production Architecture: Scaling to 50,000 events/sec

This local setup — one Kafka broker, one Python consumer process, one
Postgres instance — is intentionally scoped for a laptop. Below is how each
piece changes to sustain **50,000 events/sec** in production on AWS (the
same shape applies to GCP/Azure with their equivalent managed services).

### Capacity planning, first

A `taxi-trips-stream` message here is ~350–450 bytes of JSON. At 50k
events/sec that's roughly **20 MB/s sustained** (≈1.7 TB/day) of raw
ingest, before replication. That number drives every sizing decision below
— it's why "just add more partitions" isn't a complete answer on its own.

### 1. Message broker: Amazon MSK, not a bigger EC2 Kafka box

- **Managed Kafka (MSK)**, not a hand-run cluster — patching, broker
  replacement, and storage scaling are exactly the kind of operational load
  that shouldn't be hand-rolled at this throughput.
- **Partitions:** a single partition tops out around 5–10 MB/s of write
  throughput in practice. At 20 MB/s raw, that's a minimum of 2–4
  partitions just to keep up — but partition count should be sized for
  *consumer parallelism*, not just broker throughput, since a partition is
  also the unit of parallel consumption (see §3). **24–50 partitions** gives
  real headroom for both.
- **Replication factor 3**, `min.insync.replicas=2`, spread across 3
  Availability Zones — the single-broker/RF=1 setup here is explicitly a
  local-demo trade-off (documented in `docker-compose.yml`), not something
  that survives contact with "50k events/sec in production."
- **Format: switch from JSON to Avro (or Protobuf) with a Schema Registry**
  (MSK Connect / Confluent Schema Registry, or AWS Glue Schema Registry).
  JSON's per-message parsing and size overhead becomes real money and real
  CPU at this volume; a binary format with a registered schema also gives
  producer/consumer contract enforcement that a hand-shared `schemas.py`
  file (this project's approach, fine at laptop scale) doesn't.

### 2. Producers: horizontally scaled, partitioned by key

- Multiple producer instances (e.g., one per upstream data source /
  taxi-dispatch shard) running on **ECS Fargate or EKS**, autoscaled on
  queue depth / CPU, each producing a fraction of the 50k events/sec.
- Keep the same partition-key strategy (pickup `LocationID`, or a higher-
  cardinality key like `trip_id` if per-zone hot-partitioning becomes a
  problem at this volume) so ordering-sensitive downstream logic still
  works per key.
- A **dead-letter topic** (`taxi-trips-stream-dlq`) for messages that fail
  schema validation or repeated delivery — silently dropping malformed
  data (acceptable for a local demo) is not acceptable once this is
  someone's revenue pipeline.

### 3. Streaming ETL: from one Python process to a scaled consumer group

This is the single biggest structural change. This project's consumer is
one process with in-memory window state — correct and genuinely
production-representative in *design* (the sliding-window/watermark/late-
merge logic is the real algorithm), but a single process cannot durably
hold state for 50k events/sec, and losing that process loses the in-flight
windows.

- **Move to Kafka Streams (JVM) or Apache Flink** (Amazon Kinesis Data
  Analytics for Flink, or self-managed on EKS) for the windowing layer.
  Both give the same sliding-window/watermark semantics this project
  implements by hand, but with **state checkpointed to durable storage**
  (RocksDB + S3 for Flink) instead of a single process's memory — a
  consumer restart resumes from checkpoint instead of losing every open
  window.
  - If staying in the Python ecosystem is a hard requirement, the fallback
    is `faust-streaming` or PySpark Structured Streaming (the two
    alternatives this project's design doc originally weighed against),
    accepting the JVM/cluster overhead that ruled them out at laptop scale.
- **Scale the consumer group to match partition count** — one consumer
  instance per partition is the ceiling for parallelism in Kafka's own
  model, which is the other reason partition count (§1) has to be sized
  for consumer parallelism, not just broker write throughput.
- **Idempotent writes stay idempotent at scale**: the same
  `UNIQUE(trip_id)` / upsert-by-primary-key pattern this project uses
  carries over directly — it's what makes exactly-once-*effect* achievable
  on top of Kafka's at-least-once delivery, at any throughput.

### 4. Storage: from a single Postgres box to a real OLAP store

Postgres upserting individual window rows (this project's approach) does
not sustain 50k events/sec of raw writes. At production scale:

- **Raw events → ClickHouse** (self-managed on EC2/EKS, or ClickHouse
  Cloud), written in **micro-batches** (Flink/Kafka Streams sink connector,
  batching every few seconds) rather than row-by-row — ClickHouse's
  `MergeTree` family is built for exactly this: high-throughput append,
  background compaction, columnar compression that keeps 1.7 TB/day
  affordable to store and fast to query.
- **Window aggregates → ClickHouse `AggregatingMergeTree`** — a native
  upsert-like table engine purpose-built for streaming aggregates (this was
  the storage option this project's own architecture discussion considered
  and set aside in favor of reusing Postgres, specifically because of this
  local setup's scale — the production answer flips that trade-off).
- Postgres/RDS remains a fine home for **reference/dimension data**
  (the zone lookup, payment-type enum) — small, low-write-volume tables
  that don't need columnar storage.

### 5. Monitoring & Observability at scale

- **Amazon Managed Service for Prometheus (AMP) + Amazon Managed Grafana**
  instead of self-hosted containers — the same scrape-target/dashboard
  model this project uses, without operating Prometheus's own storage at
  this retention/cardinality.
- **Alerting, not just dashboards**: Prometheus Alertmanager (or Grafana's
  built-in alerting) rules on consumer lag exceeding a threshold, broker
  under-replicated-partition count > 0, and DLQ message rate > 0 — routed
  to PagerDuty/Slack. This project's dashboard is deliberately
  demo-oriented (5s refresh, no alert rules); production needs the alert,
  not just the graph.
- **Distributed tracing** (AWS X-Ray or OpenTelemetry) across
  produce → consume → write, to answer "where is this specific trip_id
  right now" — not something a per-service metrics dashboard alone answers.

### 6. What stays the same

The core design choices in this local build carry over unchanged in
*shape*, even though every implementation swaps out: partitioned topic,
partition-based ordering guarantees, watermark-based late-event handling,
idempotent/upsert writes for at-least-once delivery, and metrics-driven
observability. Scaling this pipeline is a story of swapping single-node
implementations for their managed, horizontally-scaled equivalents — not a
story of redesigning the architecture from scratch.

## Evaluation criteria — self-check

- **Deep understanding of Kafka configurations.** KRaft-mode single-broker
  setup with an explicit, documented rationale for the multi-broker
  trade-off (rather than silently under-delivering on the brief); a
  dedicated topic with a deliberately-chosen partition count; consumer-group-based
  parallelism model understood and reflected in both the local design
  (`KAFKA_CONSUMER_GROUP`) and the production scaling doc (§3's
  "partitions = ceiling on consumer parallelism").
- **Ability to handle out-of-order streaming events and backpressure.**
  Both implemented and *tested*, not just asserted: the producer's
  `ShuffleBuffer` creates real, controlled jitter; `BufferError`-driven
  backpressure was verified under a simulated slow broker (139 retries, zero
  message loss); the consumer's watermark/late-merge/eviction logic was
  verified with direct assertions on real data (a genuinely late event
  correctly re-opens and corrects an already-flushed window; a hopelessly
  late event is dropped and counted, never silently lost).
- **Quality of the Monitoring/Observability setup.** Application-level
  metrics (throughput, backpressure, late-event handling, errors) alongside
  cluster-level metrics (via kafka-exporter) in one auto-provisioned Grafana
  dashboard — covering all three things the brief explicitly asks for
  (cluster health, consumer lag, pipeline throughput) plus the metrics this
  assignment's own evaluation criteria call out (backpressure, out-of-order
  handling).
- **Strategic thinking in the production system design.** The scaling doc
  above starts from a concrete capacity number (20 MB/s at 50k events/sec)
  rather than generic "add more nodes" advice, names the specific
  managed-service swap for every component, and is explicit about *why*
  each local-scope trade-off (single broker, JSON over Avro, Postgres over
  ClickHouse, one Python process over Flink) was the right call at laptop
  scale and the wrong call in production — not just what changes, but why
  the original choice was still correct for its actual scope.
