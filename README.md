# Telemetry Platform

A local, reproducible event platform for exercising the mechanics behind high-volume application telemetry: partitioned event ingestion, stream processing, data quality controls, real-time serving, observability, and recovery experiments. It is deliberately infrastructure-first: the applications here produce, process, and serve data for other teams rather than presenting an analytics dashboard as the product.

## What is implemented

- A multi-module Java 17/Gradle project with a versioned event contract shared by producers and Flink.
- A Spring Boot synthetic-event producer that publishes application, user-activity, and playback events to a six-partition Kafka topic. Rate, malformed-event rate, duplicate rate, and data cardinality are configurable.
- A Spring Boot `POST /api/v1/events` ingress endpoint for replaying data from another system or a fixture.
- A standalone Flink job that validates events, sends invalid/unparseable records to a dead-letter topic, assigns event-time watermarks, deduplicates by event ID in keyed state with a bounded TTL, archives valid events to Iceberg, and creates one-minute event-time content metrics.
- Flink checkpointing (10-second interval) and a separate TaskManager, so state recovery can be observed after a failure.
- Cassandra-backed real-time metric storage, plus a partitioned Iceberg event history stored in MinIO.
- Spring Boot Actuator, Prometheus, a provisioned Grafana data source, and the Flink web UI.
- Docker Compose infrastructure plus PowerShell load and fault-injection helpers.

The historical table is `telemetry.events`, partitioned by `event_date` and `event_type`. MinIO provides local S3-compatible object storage and the Iceberg REST catalog tracks the table metadata. The Iceberg archive commits data only after completed Flink checkpoints.

## Architecture

```mermaid
flowchart LR
  S[Synthetic producer\nor POST ingress] -->|versioned JSON events| K[(Kafka\ntelemetry.raw.v1)]
  K --> F[Flink job]
  F -->|invalid payloads| D[(Kafka DLQ\ntelemetry.dlq.v1)]
  F -->|valid, deduplicated,\n1-minute metrics| C[(Cassandra)]
  F -->|validated, deduplicated\nevent archive| I[Iceberg REST Catalog]
  I --> M[(MinIO\nS3 warehouse)]
  C --> A[Spring Boot\nconsumer API]
  P[Prometheus] --> G[Grafana]
  S -. metrics .-> P
  A -. metrics .-> P
```

Kafka partitions using `userId` as the key. The Flink job uses event time and accepts events up to 10 seconds out of order. Deduplication is keyed by user ID and event ID; its state is checkpointed alongside the stream topology. The current Cassandra table uses `(bucket_start, content_id)` as the key, which supports a targeted real-time query without scans.

## Repository layout

```text
common/        Versioned event contract and validation rules
producer/      Spring Boot synthetic producer and POST ingress API
stream-job/    Flink pipeline plus Cassandra and Iceberg sinks
consumer-api/  Spring Boot metric query API
infra/         Compose, Prometheus, and Grafana provisioning
benchmarks/    Load and fault-injection helper scripts
```

## Prerequisites

- Docker Desktop with at least 6 GB of memory available to Linux containers.
- Docker Compose v2.
- Java 17+ and Gradle 8.11+ only if running modules or tests outside Docker.

The Docker build uses Java 17 because the pinned Flink runtime supports it. The project also compiles with newer JDKs using Java 17 bytecode targets.

## Start the platform

From the repository root:

```powershell
Copy-Item .env.example .env
docker compose -f infra/docker-compose.yml up --build -d
docker compose -f infra/docker-compose.yml ps
```

The first startup may take several minutes because Cassandra initializes before the applications start. Once healthy, open:

| Service | Address | Purpose |
| --- | --- | --- |
| Flink | http://localhost:8081 | Job graph, checkpoints, task failures |
| Producer metrics | http://localhost:8082/actuator/prometheus | Publish/error metrics |
| Consumer API | http://localhost:8080/actuator/health | Consumer health and API |
| Prometheus | http://localhost:9090 | Metric queries |
| Grafana | http://localhost:3000 | Grafana UI; default local login is `admin` / `admin` |
| MinIO | http://localhost:9001 | S3 object-store console; login is `minioadmin` / `minioadmin` |
| Iceberg REST catalog | http://localhost:8181 | Iceberg catalog API |

Follow live logs with:

```powershell
docker compose -f infra/docker-compose.yml logs -f producer stream-job
```

Stop and remove containers (preserving named volumes if added later) with `docker compose -f infra/docker-compose.yml down`.

## Test with synthetic data

The default producer emits approximately 100 events/second, with 1% bad schema versions and 2% duplicate sends. These deliberately exercise the DLQ and deduplication paths.

To raise the load, update `.env` and redeploy the producer:

```powershell
.\benchmarks\load-test.ps1 -EventsPerSecond 1000
```

Useful Prometheus queries:

```promql
rate(telemetry_events_published_total[1m])
```

```promql
process_uptime_seconds{job="producer"}
```

For an end-to-end check, wait until the next minute boundary, choose a `content-N` identifier, and query its UTC minute bucket:

```powershell
curl "http://localhost:8080/api/v1/metrics/content/content-1?bucketStart=2026-12-26T18:42:00Z"
```

The endpoint returns `404` if that content had no events during that minute; this is expected for a randomly generated stream.

## Send your own data

Set `EVENTS_PER_SECOND=0` in `.env` and run `docker compose -f infra/docker-compose.yml up -d producer` to disable synthetic emission. Then post version 1 events to the producer ingress endpoint:

```powershell
$event = @{
  eventId = 'c8dd0d9e-b491-42b4-a8e2-d7c451f6c001'
  schemaVersion = 1
  eventType = 'PLAYBACK'
  eventTime = '2026-12-26T18:42:08Z'
  userId = 'user-42'
  contentId = 'content-99'
  service = 'playback-service'
  attributes = @{ region = 'us-central'; session_id = 'session-1' }
} | ConvertTo-Json -Depth 4

Invoke-RestMethod -Method Post -Uri http://localhost:8082/api/v1/events -ContentType 'application/json' -Body $event
```

The v1 contract is:

```json
{
  "eventId": "globally-unique-id",
  "schemaVersion": 1,
  "eventType": "APPLICATION | USER_ACTIVITY | PLAYBACK",
  "eventTime": "ISO-8601 UTC timestamp",
  "userId": "partitioning and state key",
  "contentId": "required for PLAYBACK",
  "service": "event source",
  "attributes": { "optional": "metadata" }
}
```

The ingress endpoint rejects invalid payloads immediately. Invalid records that arrive directly in Kafka are instead captured in `telemetry.dlq.v1`, preserving raw payloads and a reason so source systems can be repaired and data replayed.

## Reliability and failure experiments

Run the TaskManager interruption experiment:

```powershell
.\benchmarks\fault-injection.ps1 -Experiment taskmanager-stop
# inspect failure/recovery in the Flink UI, then:
docker compose -f infra/docker-compose.yml start taskmanager
```

The job is configured to checkpoint every 10 seconds. Compare its checkpoint duration and restart behavior in Flink before and after the interruption. The producer-stop experiment confirms that the stream drains normally when ingestion ceases:

```powershell
.\benchmarks\fault-injection.ps1 -Experiment producer-stop
docker compose -f infra/docker-compose.yml start producer
```

## Local development

Compile and test the shared contract:

```powershell
gradle test
```

Build the Flink deployable artifact:

```powershell
gradle :stream-job:shadowJar
```

Flink is intentionally not a Spring Boot application. It is a separate runtime with its own scheduler, checkpoint coordinator, state, and restart behavior. Spring Boot is used for the edges of the platform—event generation/ingress and data consumption—where its configuration, HTTP support, health checks, and Micrometer integration are valuable.

## Delivery semantics and limitations

- Kafka producer idempotence is enabled and uses `acks=all`.
- The DLQ sink is at-least-once. Cassandra writes are replay-safe because Flink generates one deterministic row per `(bucket_start, content_id)`, and Cassandra overwrites that key rather than incrementing a counter.
- Iceberg commits occur on completed Flink checkpoints, which makes its historical snapshots checkpoint-consistent. Do not aggressively expire snapshots or orphan files while the job is running.
- Deduplication state expires after 60 minutes by default (`DEDUPLICATION_TTL_MINUTES`), using processing-time timers. Set the TTL longer than the expected duplicate/replay horizon.
- Compose uses single-node Kafka and Cassandra for portability. It is a reliability lab, not a production HA deployment.
- Secrets and TLS are intentionally omitted from the local setup; production deployments should use authenticated Kafka/Cassandra, a schema registry, secret management, and encrypted transport.

## Future work

1. Add a historical query service (for example Trino or Spark SQL) over the Iceberg catalog.
2. Add Avro/Protobuf plus a schema registry and explicit compatibility tests for contract evolution.
3. Add Cassandra lightweight transactions or a transactional sink when stronger than idempotent replay behavior is required.
4. Add Grafana dashboards for throughput, consumer lag, watermark delay, checkpoint time, DLQ rate, and JVM resources.
5. Add Testcontainers integration tests and automated chaos scenarios in CI.
