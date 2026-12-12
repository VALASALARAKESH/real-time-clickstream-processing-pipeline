# Real-Time Clickstream Processing Pipeline

![Status](https://img.shields.io/badge/Status-Architecture%20Case%20Study-blue)
![Cloud](https://img.shields.io/badge/Cloud-AWS-orange)
![Processing](https://img.shields.io/badge/Processing-Streaming%20%2B%20Batch-teal)

A system design for a large-scale clickstream platform that converts web and mobile interactions into user sessions, continuously updates recommendation features, and serves historical analytics through a data warehouse.

> **Project status:** Architecture and design documentation with synthetic event examples. No AWS resources have been deployed, no recommendation model has been trained, and the throughput and latency figures are design targets, not measured results. This is a hypothetical interview scenario, not a description of Amazon's internal systems.

## Contents

- [Business problem](#business-problem)
- [Requirements](#requirements)
- [System architecture](#system-architecture)
- [Technology stack](#technology-stack)
- [Event ingestion and contracts](#event-ingestion-and-contracts)
- [Sessionization](#sessionization)
- [Identity resolution](#identity-resolution)
- [Real-time recommendations](#real-time-recommendations)
- [Data lake and warehouse](#data-lake-and-warehouse)
- [Capacity planning](#capacity-planning)
- [Reliability and recovery](#reliability-and-recovery)
- [Security and governance](#security-and-governance)
- [Trade-offs](#trade-offs)
- [Implementation roadmap](#implementation-roadmap)
- [References](#references)

## Business problem

An online retailer receives more than 500 million interaction events per day from its website and mobile applications. Product teams want recommendations that respond to current behavior, while analysts need reliable sessions for conversion funnels, customer journeys, and experiments.

A visitor may view several products anonymously, log in, add an item to their cart and later purchase it. They might simultaneously browse on another device, lose mobile connectivity or send duplicate events after retrying a request. A simple periodic ETL job cannot meet all of these needs at the required freshness.

The system separates immediate feature updates from session finalization and historical analytics. All three share a common event contract and canonical event stream; they do not have to share the same processing latency or storage engine.

## Requirements

| Requirement | Design target |
|---|---|
| Event volume | 500M+ events/day |
| Peak ingestion | 50,000 events/second |
| Session boundary | Inactivity gap of at least 30 minutes |
| Recommendation features | Sub-second freshness for connected, on-time, priority events under normal load |
| Recommendation API | Sub-second end-to-end response; separate from feature freshness |
| Raw warehouse events | Minutes after cloud ingestion; initial p95 objective of 5 minutes |
| Completed sessions | Initial p95 objective of 5 minutes after session emission, not after the first click |
| Identity | Link verified anonymous browsing to authenticated accounts; preserve concurrent device sessions |
| Schema | Support monthly additions with compatibility checks |
| Cost | Allocate low-latency resources to behavior needed online; batch historical computation |

Non-functional goals include horizontal scaling, bounded state, replay, data quality, privacy, and isolation between online serving and analytical workloads. The freshness objectives exclude disconnected clients until their events arrive; track client-to-cloud delay separately. All SLOs require load and failure testing.

## System architecture

### Supplied reference architecture

![Real-Time Clickstream Processing Pipeline — supplied reference](assets/architecture.png)

The supplied diagram shows web and mobile sources, Kinesis streams, Flink sessionization and enrichment, a Redis serving layer, S3/Redshift analytics, and supporting orchestration. Some arrows and the 20-shard annotation are ambiguous or insufficient at the proposed peak. The refined architecture below is the implementation proposal and supersedes those details. The image is provided as reference material; verify redistribution rights before publishing it publicly.

### Refined architecture

```mermaid
flowchart TD
    W[Web SDK] --> API[Authenticated ingestion API]
    M[Mobile SDK] --> API
    B[Backend purchase and login events] --> API
    API --> K[Amazon Kinesis: raw-clicks]
    API -. invalid events .-> Q[Quarantine]
    G[AWS Glue Schema Registry] -. schema contract .-> API
    K --> F[Apache Flink: validate, deduplicate, enrich]
    K --> FH[Amazon Data Firehose]
    FH --> S3[Amazon S3: raw archive]
    C[Catalog and profile CDC] --> F
    F --> S[Keyed session state and event-time timers]
    S --> SF[Kinesis: session-features]
    S --> SS[Kinesis: sessions and corrections]
    S --> IL[Kinesis: identity-links]
    SF --> P[Versioned feature materializer]
    IL --> P
    P --> D[(DynamoDB features)]
    D --> R[Redis cache updater]
    R --> RC[(Redis)]
    APP[Website and mobile app] --> REC[Recommendation API]
    REC --> RC
    REC --> D
    SS --> L[Firehose: derived records]
    IL --> L
    L --> CUR[S3: curated sessions and links]
    S3 --> GL[Glue: normalize and backfill]
    CUR --> GL
    GL --> ST[Redshift staging and MERGE]
    ST --> BI[QuickSight dashboards]
    S3 --> AT[Athena ad hoc analysis]
    AF[Airflow] -. schedule reconciliation .-> GL
    CW[CloudWatch] -. monitoring .-> F
    F -. checkpoints .-> CP[S3 checkpoint storage]
```

The arrows into Redis and DynamoDB from the recommendation API denote read requests. The cache updater applies committed feature versions. The login and click events enter through the same ingestion boundary so that identity handling is part of the canonical data flow. The registry, orchestration and monitoring are control-plane dependencies, not sequential data transformations.

### Three consumption paths

| Path | Data flow | Value |
|---|---|---|
| Online features | Raw clicks → Flink → feature stream → DynamoDB/Redis → recommendation API | Personalize while a session is active |
| Session analytics | Flink session summaries and corrections → S3 → Redshift | Funnel and journey analysis without re-sessionizing every click |
| Raw history | Raw clicks → Firehose → S3 → Glue/Redshift or Athena | Audit, event-level analytics, backfill and model training |

Identity-link events are consumed by both online feature and analytical materializers. Keeping a durable raw archive allows derived views to be rebuilt when business rules change.

## Technology stack

| Component | Technology | Reason for selection |
|---|---|---|
| Event collection | Web/mobile SDKs, API Gateway and ingestion service | Authenticated, validated and retryable intake |
| Event log | Amazon Kinesis Data Streams | Partitioned replayable stream and AWS integrations |
| Stream processing | Apache Flink (AWS Managed Service for Apache Flink) | Keyed state, event-time windows, timers and checkpointing |
| Schema management | AWS Glue Schema Registry | Versioned data contracts |
| Durable feature store | DynamoDB | Key-based lookups and conditional writes |
| Hot feature cache | Redis / ElastiCache | Low-latency reads |
| Recommendation serving | Stateless API and model inference | Score candidates using current context |
| Data delivery | Amazon Data Firehose | Buffered stream-to-S3 delivery |
| Storage | Amazon S3, Parquet curated datasets | Durable replay and efficient analytical scans |
| Batch transformation | AWS Glue / Apache Spark | Reconciliation, compaction and backfills |
| Warehouse | Amazon Redshift | SQL analytics and dimensional models |
| Query and BI | Athena, Amazon QuickSight | Ad hoc lake queries and dashboards |
| Orchestration | Apache Airflow | Schedule bounded workflows; not per-click processing |
| Monitoring | Amazon CloudWatch | Throughput, lag, failure and latency monitoring |

Kinesis is selected consistently for raw and derived streams; MSK is an alternative, not a required second broker. Managed Flink is the proposed runtime; self-managed Flink on EKS is another deployment option with greater operational responsibility.

## Event ingestion and contracts

A browser SDK records page views, searches and product interactions. A mobile SDK records taps and app navigation, including locally buffered events on temporary disconnection. Backend services supply trusted purchase and login events. A click on a purchase button is not proof that a payment succeeded.

1. The producer generates a stable event ID before its first send and records the event timestamp in UTC.
2. The client sends a small batch over TLS; the gateway authenticates the source, applies quotas, and rejects oversized requests.
3. The ingestion service validates required fields, assigns a server receive timestamp, checks clock skew and schema compatibility, then writes to Kinesis.
4. Acknowledge only durably accepted records. Retry only failed entries with exponential backoff and jitter; use the same event IDs on retry.
5. Invalid or unsupported records go to a restricted quarantine store with a reason code. Transient transport failures are retried, not silently dropped.

### Example event

```json
{
  "event_id": "evt-0001",
  "schema_version": 1,
  "event_type": "product_view",
  "event_time": "2026-12-01T10:00:00Z",
  "ingested_at": "2026-12-01T10:00:00.150Z",
  "anonymous_id": "anon-demo-42",
  "device_id": "device-demo-web",
  "user_id": null,
  "source": "web",
  "properties": {
    "product_id": "SKU-1024",
    "category": "electronics"
  }
}
```

All identifiers and data in the examples are synthetic. See [click-event.json](examples/click-event.json), [session-link-event.json](examples/session-link-event.json) and [session-summary.json](examples/session-summary.json).

### Partitioning and deduplication

Use a stable browser/app installation or device-stream key such as `tenant_id + device_id` (for this single-tenant example, `device_id`). The ID must survive login during the current browsing context. Do not switch the raw partition key from a cookie to the account ID midway through a session: it would split ordered processing across keys. A Flink `keyBy` on the stable device key owns session state; account-level projections can use a subsequent repartitioning stage.

Kinesis arrival order is not necessarily user action order. Use event time for session membership, an event ID for duplicate detection, and trusted server evidence for identity. Producer retries and batches may reorder records. A bounded deduplication state retains event IDs for the expected retry and lateness horizon; older duplicates are handled by warehouse reconciliation. Size and test the deduplication horizon independently from the session gap.

### Schema evolution

Maintain a small versioned envelope with typed mandatory fields and optional event-specific properties. For example, a `wishlist_add` event introduces an interaction type and properties, not a breaking change to the envelope. Keep unknown compatible event types in the raw history while excluding them from features that have no defined semantic rule for them.

Use AWS Glue Schema Registry with a supported serializer/consumer integration, or validate explicitly at the ingestion service. Compatibility testing, producer rollout coordination, a versioned event dictionary and data-quality checks remain necessary. An extensible properties object does not eliminate downstream semantic changes when new events affect recommendations or business metrics.

## Sessionization

A session is a sequence of eligible interactions separated by less than 30 minutes of inactivity. The gap is measured between adjacent events, not relative to a fixed half-hour clock interval. The design treats an exactly 30-minute gap as a new session. Background telemetry and heartbeats should not keep shopping sessions open indefinitely.

### Example timeline

| Event time (UTC) | Event | Session |
|---|---|---|
| 10:00 | Product view | S1 |
| 10:10 | Search | S1 |
| 10:15 | Login | S1 (identity linked) |
| 10:20 | Add to cart | S1 |
| 10:50 | Inactivity boundary | S1 can close once the watermark reaches the boundary |
| 11:01 | Product view | S2 |

The first session has four eligible events, a 20-minute observed duration (last event minus first event), and an inactivity boundary 30 minutes after the last event. The timeout is not counted as active browsing time.

```mermaid
sequenceDiagram
    participant C as Client
    participant K as Kinesis
    participant F as Flink session operator
    participant R as Feature materializer
    participant W as Warehouse staging
    C->>K: 10:00 product_view
    K->>F: Validated event
    F->>R: Provisional session features
    C->>K: 10:15 verified login
    K->>F: Identity evidence
    F->>R: Link and feature revision
    C->>K: 10:20 add_to_cart
    K->>F: Interaction
    F->>R: Updated features immediately
    Note over F: Event-time watermark reaches 10:50
    F->>W: Completed session via derived stream and S3
    Note over F,W: Late data may generate a correction
```

### Stateful implementation

Use event-time session windows with incremental aggregation and a merge function for finalized summaries. A keyed processing stage maintains immediate online features with bounded lists or sketches and emits revisions before windows close. Both branches consume the same deduplicated stream; the online path must never wait for the final session trigger.

Proposed starting parameters: 30-minute gap, 10-second out-of-orderness allowance in watermarks, 10-minute allowed lateness after window closure, and idle-source detection. Tune these values using observed delay distributions. Event-time timers fire when the watermark passes their threshold, not simply because wall time elapses. If all input is quiet, watermark progression can stall; a separately monitored processing-time idle mechanism can emit provisional closure, later reconciled with event-time results.

A late 10:40 interaction can extend S1's boundary from 10:50 to 11:10 and bridge it to the 11:01 interaction if still within the correction horizon. The session output therefore uses versioned upserts plus explicit supersession/tombstone records when a late bridge merges previously emitted sessions. Maintain session IDs and aliases in keyed state; when two windows merge, pick a deterministic surviving ID and retract obsolete IDs. For events beyond allowed lateness, retain them in the raw lake and rebuild affected device/time ranges with the same gap definition. Publish the resulting corrections, rather than counting both old and merged sessions.

Online features can be provisional. Do not use historical late arrivals to regress current features; apply event-time-aware update rules. Long-lived sessions need a separate state bound (for example, bounded recent-product lists, state snapshots, and a documented maximum tracking horizon) rather than assuming inactivity alone bounds memory.

## Identity resolution

A visitor may start with an anonymous cookie and later authenticate. Preserve the stable device-session key and attach verified account identity through a separate mapping. Never infer that two devices are the same person merely because their IP, location or browser resembles another device.

```mermaid
flowchart LR
    A[Anonymous web session] --> L[Verified login: device and account]
    L --> I[Versioned identity link]
    I --> S[Same device session: account attribution]
    I --> P[Account-level feature projection]
    I --> W[Warehouse identity bridge]
    M[Mobile session with verified account] --> P
    M --> W
```

The link includes device ID, anonymous ID, account ID, effective interval, link version and evidence source. Only a verified authentication service may publish authoritative login/link events; arbitrary client `user_id` values are not proof of identity. During a permitted lookback interval (typically the current anonymous session), earlier events can be attributed to the account. Do not overwrite immutable raw events. Materialize corrected summaries and identity mappings instead.

Logout, account switching and shared devices close the authenticated association. Subsequent anonymous activity remains separate until new evidence is available. Respect consent and purpose restrictions before retrospectively linking data. The mapping is versioned and replayable.

For simultaneous web and mobile sessions, preserve each device's session ID and metrics, but combine permitted features in a separate account-level projection keyed by user ID. Cross-device account attribution is not necessarily a single merged behavioral session. A mobile session with no verified account link must remain anonymous; a desktop login alone cannot establish that association.

## Real-time recommendations

The recommendation system consumes continuously updated features rather than finished sessions. Examples include recently viewed product IDs, category frequencies, cart activity and known purchase history. Use bounded state and a clear feature definition/version; do not store unlimited click arrays in Redis or DynamoDB items.

1. Flink emits a feature snapshot or delta after processing a relevant interaction. Short coalescing windows can suppress redundant updates if the latency budget permits.
2. A materializer updates DynamoDB with a conditional version check. Duplicate deliveries cannot increment features twice: prefer absolute snapshots, or record a stable mutation ID for non-idempotent deltas.
3. A change-driven cache updater refreshes Redis with the same version; older updates must not replace newer ones. Cache-aside reads use bounded staleness and version-aware fills.
4. The recommendation API retrieves device context and, when authorized, account features; it scores available product candidates with an independently trained model or a rule-based baseline.
5. If features are missing, stale or unavailable, use category popularity or another safe fallback. Record feature age and fallback rate separately from inference latency.

The pipeline provides inputs to recommendation models; it does not itself prove recommendation accuracy or business uplift. Training can use curated historical events, point-in-time joins and temporal holdouts. Validate data leakage, feature parity, model version and evaluation metrics before serving.

### Illustrative latency budget

| Stage | Allocation |
|---|---:|
| Ingestion and durable stream write | 150 ms |
| Flink processing and enrichment | 200 ms |
| Feature stream and materialization | 250 ms |
| Change-driven cache visibility | 200 ms |
| Total feature freshness budget | 800 ms |
| Separate recommendation API budget | 900 ms |

These are allocations, not benchmarks. Summed component percentiles are not an end-to-end percentile guarantee. Measure actual end-to-end p95 and p99 under realistic peak traffic, checkpointing and failure scenarios. A 30-second periodic Redis refresh is not compatible with sub-second feature freshness.

## Data lake and warehouse

Firehose archives accepted raw events to S3 independently of Flink. Use an ingestion-date/hour layout for raw objects and a curated event-date/hour layout for analytics. Partition by bounded time fields rather than high-cardinality user identifiers. Store curated data in compressed Parquet; compact small files as needed. Keep raw event IDs and original timestamps to enable reproducibility.

Flink sends completed sessions, identity links and revisions to derived streams. Firehose persists them to S3. A lightweight loader reads completed manifests or object notifications, validates records, loads Redshift staging tables and merges by stable IDs and versions. Aim for minute-scale loads rather than hourly re-sessionization. Firehose buffering size and interval are delivery hints, not strict latency guarantees; monitor actual delivery time.

AWS Glue/Spark runs separately for raw-event normalization, late-event reconciliation, compaction and historical backfills. A backfill includes overlapping time ranges sufficient to reconstruct session boundaries, with identity mappings effective at the event time. Backfills must not publish historical features to the live cache. Airflow coordinates dependencies, retries, validation and scheduled reconciliation. Do not start a heavyweight Glue job per click or use Airflow as the online stream processor.

### Analytical data model

| Table | Grain | Example fields |
|---|---|---|
| `fact_click_event` | One accepted logical event | event_id, event_time, device_id, event_type, product_key |
| `fact_session` | One canonical device session | session_id, start_time, last_event_time, event_count, conversion_flag, version |
| `bridge_session_identity` | One versioned session-to-account association | session_id, user_key, effective_from, effective_to, evidence |
| `dim_product` | Product or product version | product_key, sku, category |
| `dim_user` | Restricted pseudonymous account | user_key, approved analytical attributes |
| `dim_date` | Calendar date | date_key, day, month |

Redshift constraints such as primary keys are informational rather than a duplicate-prevention mechanism. Deduplicate staging rows, serialize conflicting loads, use transactional merges and handle superseded session IDs. Select distribution and sort keys after observing joins and data skew. Keep sensitive identity tables behind restricted views.

Example KPIs: sessions by device, product views per session, funnel progression, and percentage of eligible sessions with a verified purchase. Revenue and conversions must come from trusted backend events; avoid counting duplicate client purchase clicks. QuickSight reads curated warehouse datasets; Athena supports restricted lake analysis. Neither dashboard should query the live feature store for large analytical scans.

## Capacity planning

Assume 500M logical events/day, 50K events/sec peak, 1 KiB average encoded record including key and envelope, and one logical event per Kinesis record (no producer aggregation). Use provisioned-mode sizing for the worked example.

| Quantity | Calculation | Estimate |
|---|---|---:|
| Average rate | 500,000,000 / 86,400 | 5,787 events/sec |
| Peak-to-average ratio | 50,000 / 5,787 | 8.64x |
| Daily payload | 500M × 1,024 bytes | 512 GB (477 GiB) |
| Peak payload | 50K × 1,024 bytes | 51.2 MB/sec (48.8 MiB/sec) |
| Seven-day raw payload | 512 GB × 7 | 3.58 TB before compression/overheads |
| Record-rate minimum shards | ceil(50,000 / 1,000) | 50 |
| Conservative byte-rate minimum | ceil(51.2 MB/sec / 1 MB/sec) | 52 |
| Illustrative initial allocation | 80 shards | ~62.5% average peak record utilization under uniform distribution |

The conservative byte calculation uses decimal MB. The actual service documents MiB in some APIs and MB in others; validate effective throughput including partition key and serialization overhead. Standard shard write capacity is 1,000 records/sec and approximately 1 MB/sec sustained. Twenty shards cannot handle 50K unaggregated records/sec. Producer aggregation can reduce physical record counts, but does not remove byte or hot-key limits. Provisioned shard count is a planning estimate, not a benchmark; verify record size distribution, skew, quotas, read bandwidth and downstream capacity. With on-demand capacity, plan for sudden traffic growth and service quotas instead of assuming instant scaling.

Flink and Firehose independently consume the raw log. Shared-throughput reads are subject to aggregate per-shard bandwidth; enhanced fan-out can isolate supported consumers at additional cost. Derived streams also need their own sizing. Measure backlog and resharding behavior ahead of peak events.

### Session state sizing

At 50K events/sec, a 30-minute peak interval contains 90M events, not necessarily 90M active sessions. Assume 10M concurrent active sessions for a deliberately conservative sizing exercise. If each aggregate occupies 2 KiB, 10M × 2 KiB ≈ 20.5 GB of logical aggregate state. This excludes recent-event buffers, deduplication, identity mappings, indexes, state backend overhead and checkpoints. Keeping 50 complete 1 KiB events per session instead would require approximately 512 GB of payload alone. Bound recent product lists, aggregate incrementally, and archive full history to S3 rather than indefinitely keeping it in Flink state. Benchmark actual state and recovery times using a disk-backed state backend and checkpoint storage.

Feature materialization can approach peak event rate if every event emits one update. DynamoDB write sizing must account for item size, multiple projections, transactions if used, replication and hot keys. As an illustrative baseline, 50K writes/sec of items up to 1 KiB requires about 50K standard write capacity units/sec (before retries and additional writes). Coalesce updates where safe, keep per-session and account views separate, and monitor partition skew. A hot account or bot should not monopolize processing. Cache capacity depends on active keys, object size, replica count, memory overhead and eviction policy; determine it from measurements rather than a fixed arbitrary cluster size.

## Reliability and recovery

### Failure handling

| Failure | Proposed response |
|---|---|
| Mobile network interruption | Durable bounded device queue, original event IDs and timestamps, retry when connected |
| Kinesis throttling | Backoff, retry failed batch entries, monitor per-shard utilization and split hot capacity where useful |
| Duplicate event | Deduplicate within a bounded horizon, then warehouse reconciliation |
| Out-of-order event | Event-time session windows and corrections; archive events beyond allowed lateness |
| Flink worker/job restart | Restore successful checkpoint and resume from recorded stream positions |
| Feature materializer throttling | Bounded retries and backpressure on the derived stream; alert on freshness degradation |
| Redis unavailable | Read DynamoDB with rate protection or serve safe recommendation fallback |
| Firehose/S3 delivery failure | Monitor delivery errors, preserve backlog within retention and replay missing ranges |
| Warehouse load failure | Retry immutable input manifest, stage and merge idempotently |
| Schema mismatch | Quarantine with schema version and reason; repair and replay |
| Late login or identity correction | Versioned identity update, reprocess permitted device history and revise affected projections |

Configure periodic Flink checkpoints (initial interval 60 seconds), durable S3 storage, restart policies and savepoints for controlled upgrades. Checkpoints capture operator state and source positions; actual recovery duration depends on state size, available resources and backlog. A 60-second checkpoint interval does not promise a 60-second recovery or an exactly-once external side effect.

Design the source and sink behavior together. Flink can restore consistent internal state from checkpoints with compatible sources, but external writes require transactional or idempotent protocols. Durable stream outputs may be delivered more than once. Materializers must enforce stable mutation IDs or versioned snapshots; projection generation IDs and a controlled cutover prevent old backfills from replacing live versions. When a restart replays old inputs, retain deduplication metadata and reject stale revisions. Periodically reconcile state with archived events. Never claim end-to-end exactly-once or zero data loss without validating every boundary.

A seven-day stream retention period is an initial replay horizon, not a complete disaster recovery policy. Retain raw data in S3 according to privacy policy, use separate checkpoint storage and test restoring to a clean environment. If a failure outlasts stream retention, rebuild from archived events where available. Data that was never durably accepted or was lost on a device may be unrecoverable. Define and test recovery objectives rather than assuming a two-minute restart.

### Observability and validation

- Ingestion: accepted/rejected records, throttling, retry rate, producer-to-cloud delay and event ID duplicates.
- Streaming: source lag, watermark lag, late event count, backpressure, active keys, checkpoint duration/failure and state growth.
- Serving: feature age p95/p99, cache hit rate, DynamoDB throttling, API latency, fallback frequency and error rate.
- Warehouse: raw and completed-session freshness, load failures, duplicate IDs, superseded sessions and event count reconciliation.
- Identity: unlinked session ratio, trusted-link failures, stale mappings and consent violations.

Use CloudWatch dashboards and alarms with actionable runbooks. Track freshness, correctness and availability independently. Validate session boundaries, duplicate suppression, identity evidence and warehouse reconciliation with deterministic synthetic fixtures. Run failure injection during load tests and compare live aggregates against an offline reference implementation.

## Security and governance

Collect only event properties necessary for defined analytics and recommendation purposes. Do not log passwords, access tokens, payment details, sensitive query parameters or full unfiltered URLs. Sanitize event properties before archival. Use pseudonymous device/account identifiers and restrict the mapping table. Verify consent and purpose before identity linking, personalization or cross-device aggregation; enforce retention and deletion in raw and derived datasets as applicable. The exact requirements depend on the deployment jurisdiction and policy.

Use TLS, encryption at rest with managed keys, scoped IAM roles, private network paths where supported, secret management, audited data access and separate production/development environments. Treat producer identity and event identity as distinct concepts: authenticated transport does not guarantee that an arbitrary client field is truthful. Validate trusted purchase and login events at the server boundary. Apply rate limits and bot detection without corrupting legitimate user activity metrics.

A deletion workflow must propagate to caches, feature stores, warehouse, identity bridge, lake objects and backups as required by the retention policy. Replays must consult deletion markers to avoid restoring deleted profiles. Keep access to quarantine records restricted because malformed records can contain unexpected personal information.

## Trade-offs

| Decision | Benefit | Cost or limitation |
|---|---|---|
| Kinesis vs MSK | Managed AWS integration and replay | Service quotas, cloud coupling; MSK may suit existing Kafka ecosystems |
| Flink vs Spark Structured Streaming | Fine-grained stateful event-time processing and low-latency updates | Operational complexity; Spark is a valid stateful alternative, especially for micro-batches |
| Device-based session keys | Stable identity through login | Requires a separate account-level aggregation stage |
| Immediate provisional features | Recommendations respond before session closure | Features may be corrected as late data arrives |
| Bounded allowed lateness | Limits state and latency | Very late events need reconciliation |
| DynamoDB + Redis | Durable key-based views plus low-latency serving | Cache coherence and additional cost |
| S3 + minute-scale warehouse loads | Efficient historical analytics and replay | Not intended for per-click online serving |
| Hot versus cold event paths | Spend low-latency resources where valuable | Must keep all session-defining interactions available to sessionization |

Search, cart, product view and verified purchase events may affect recommendations and session boundaries; do not automatically delay them by five minutes. Route telemetry that cannot influence either result to a cheaper path. Keep a shared schema and canonical history so routing decisions do not silently alter metric definitions. Batch model training, compaction, reconciliation and long-window analytics. Use managed-runtime scaling and benchmark the relationship between parallelism, partition count, checkpoint pressure and cost. No fixed savings percentage is asserted.

## Implementation roadmap

This repository contains design documentation and examples, not runnable infrastructure. A practical proof of concept could be implemented in the following stages:

1. Build a deterministic synthetic clickstream producer with duplicate, delayed, login and cross-device scenarios.
2. Deploy a local stream broker (Kafka can stand in for Kinesis for a local prototype) and a Flink job with stable keys and event-time sessions.
3. Implement provisional features, session revisions, identity mapping and idempotent materialization using a local database and Redis.
4. Archive raw events, design the analytical tables and build the session/click reconciliation workflow.
5. Deploy a small AWS test environment using infrastructure as code, verify permissions, configure checkpoints and measure end-to-end freshness.
6. Scale synthetic load incrementally, record observed throughput, resource cost, state size, p95/p99 latencies and recovery behavior. Publish reproducible results only after measurement.

### Acceptance test cases

| Scenario | Expected behavior |
|---|---|
| Events at 10:00 and 10:29 | Same session |
| Events at 10:00 and 10:30 | Separate sessions under the chosen gap policy |
| Login during anonymous session | Same device session; versioned account attribution |
| Concurrent authenticated web and mobile browsing | Two device sessions and shared permitted account features |
| Desktop login without mobile identity evidence | Mobile session remains anonymous |
| Duplicate event with identical ID | No double increment within deduplication horizon |
| Late event bridges sessions | Merge and retract superseded session output |
| Flink restart from checkpoint | Reprocess as needed without duplicate logical sink effects |
| New compatible wishlist event | Preserved in history; feature semantics added deliberately |
| Redis outage | Bounded database fallback or safe default |
| No explicit logout | Session closes on inactivity boundary subject to watermark progress |

## References

### Design foundations

- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (2022), Chapters 2–3 (lifecycle and architecture), 7 (ingestion), 8 (transformation) and 9 (serving).
- Martin Kleppmann, *Designing Data-Intensive Applications* (2017, first edition), Chapters 6 (partitioning), 8 (distributed system failures), 10 (batch processing), and 11 (stream processing and event time).
- Paul Crickard, *Data Engineering with Python* (2020), Chapters 7 (production pipeline features), 9 (monitoring), 13 (Kafka streaming) and 14 (Spark processing).

### Technical documentation

- [Kinesis Data Streams quotas and limits](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html)
- [Kinesis PutRecords API](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_PutRecords.html)
- [Apache Flink windows, session gaps and allowed lateness](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/)
- [AWS Glue Schema Registry integrations](https://docs.aws.amazon.com/glue/latest/dg/schema-registry-integrations.html)
- [Amazon Data Firehose buffering hints](https://docs.aws.amazon.com/firehose/latest/APIReference/API_BufferingHints.html)

The case study is based on a user-supplied interview problem and reference solution. The refined design, examples and calculations are independently written; the reference picture is included for context and is not claimed as original artwork. Verify permission before redistribution.

---

**Key engineering takeaway:** A session is a delayed, correctable analytical result; recommendation context is an immediate, provisional serving result. A single canonical event stream can support both without forcing them to share the same latency or consistency model.
