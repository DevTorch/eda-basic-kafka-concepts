# eda-basic-kafka-concepts

Production-grade demo project for **Spring Boot 3.5+ + Spring Kafka** in an **event-driven** style.

## What’s inside

### Kafka
- **Kafka cluster in Docker Compose**: **5 brokers** (KRaft), no ZooKeeper (official Apache image)
- **Topic creation is done by Spring Boot** (no init container):
  - `eda.basic.simple-events` — partitions=**5**, replication factor=**3**
  - `eda.basic.simple-events.DLT` — partitions=**5**, replication factor=**3**
- **Producer**
  - JSON payload (`SimpleEvent`) via `JsonSerializer`
  - per-message log: send #, topic, partition, offset, key, publishedAt
  - batch summary log: distribution by partition, duration, ok/failed
- **Consumer**
  - **manual acknowledgment** (no auto-commit)
  - **DefaultErrorHandler + DeadLetterPublishingRecoverer**
    - retry with exponential backoff
    - after retries exhausted -> message is published to DLT

### REST API + OpenAPI
- Publish N events: `POST /api/v1/publish?count=...`
- Swagger UI: `/swagger-ui.html`
- OpenAPI JSON: `/v3/api-docs`

### Monitoring
- **Prometheus** (scrapes metrics)
- **Grafana** (dashboards, auto-provisioned)
- **kafka-exporter** (consumer group lag, topic/partition metrics)
- **Spring Boot Actuator** with Prometheus registry (`/actuator/prometheus`)

> Deep broker internals (thread pools, request latencies, GC, ISR transitions) require JMX exporter.
> This lab starts with kafka-exporter because it already provides lag and many key Kafka health signals.

---

## Requirements
- Docker + Docker Compose
- Java 21 (for local run / IDEA)
- Maven 3.9+

---

## Run Kafka + Monitoring (Docker)

```bash
docker compose up -d kafka1 kafka2 kafka3 kafka4 kafka5 kafka-exporter prometheus grafana
```

### UIs
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000
  - user/pass: `admin` / `admin`
  - Dashboards auto-provisioned into folder **EDA**:
    - **Kafka Cluster & Lag (kafka-exporter)**
    - **EDA App (Spring Boot / Actuator)**

---

## Run the application

### Option A: Run from Docker
```bash
docker compose up -d app
```

Swagger UI:
- http://localhost:8080/swagger-ui.html

### Option B: Run from IDEA (host)

1) Start Kafka + monitoring:
```bash
docker compose up -d kafka1 kafka2 kafka3 kafka4 kafka5 kafka-exporter prometheus grafana
```

2) In IntelliJ Run Configuration set:
```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093,localhost:9094,localhost:9095,localhost:9096
```

3) Start the app.

Swagger UI:
- http://localhost:8080/swagger-ui.html

#### Prometheus scraping the IDEA app
Prometheus container scrapes:
- dockerized app: `app:8080`
- host app: `host.docker.internal:8080`

On Windows/macOS `host.docker.internal` works out of the box.
On Linux add to `prometheus` and `grafana` services:
```yaml
extra_hosts:
  - "host.docker.internal:host-gateway"
```

---

## Topic creation in Spring Boot (no init)
Topics are created via `KafkaAdmin` + `NewTopic` beans (see `KafkaTopicsConfig`).

For real production, topic lifecycle is usually managed outside application start-up (IaC / GitOps / platform tooling).

---

## Publish events
```bash
curl -X POST "http://localhost:8080/api/v1/publish?count=1000"
```

---

## Monitoring: what to watch

### Kafka (kafka-exporter)
- Consumer group lag: `kafka_consumergroup_lag`
- Under replicated partitions: `kafka_topic_partition_under_replicated_partition`
- Partitions per topic: `kafka_topic_partitions`

### App (Actuator)
- HTTP request rate/latency: `http_server_requests_seconds_*`
- JVM: `jvm_memory_*`, `jvm_gc_*`, `jvm_threads_*`

---

## Dev-only: stop a broker and observe rebalancing
If you run dockerized app (service `app`) and keep dev endpoint enabled:

```bash
curl -X POST "http://localhost:8080/api/v1/cluster/containers/eda-basic-kafka-concepts-kafka3/stop"
```

> ⚠️ Security note: docker.sock gives root-level access to the host. Keep disabled outside local machine.
