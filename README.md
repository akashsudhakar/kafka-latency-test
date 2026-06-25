# Kafka Producer Latency Test

A Spring Boot application for benchmarking Kafka producer latency across different `kafka-clients` library versions and producer configurations. This project was created to investigate a producer latency regression discovered after upgrading from Spring Boot 2.7.8 to Spring Boot 3.5.14.

---

## Background

A production service experienced increased Kafka producer latency after a Spring Boot upgrade:

| | Before | After |
|---|---|---|
| Spring Boot | 2.7.8 | 3.5.14 |
| spring-kafka | 2.9.x | 3.3.x |
| kafka-clients | ~3.3.x | ~3.9.x |

Initial investigation confirmed that producer configuration was **identical** in both versions — `acks=-1` (all), `enable.idempotence=true`. The regression was traced entirely to the `kafka-clients` library version, specifically changes introduced by **KIP-866** in kafka-clients 3.6.0.

---

## Root Cause: KIP-866 (kafka-clients 3.6.0)

KIP-866 added in-flight sequence validation to the idempotent producer's `Sender` thread drain loop. When `enable.idempotence=true`, every drain cycle performs validation against the idempotence state for each in-flight request. The `Sender` thread is **single-threaded** — it handles all network I/O, retries, and these validation checks serially.

Separately, the Kafka internal metrics system maintains rolling sample windows (`metrics.sample.window.ms`, default 30 seconds). When a sample window rotates, the Sender thread pays a computation cost proportional to the number of recorded metric samples. With high-throughput producers, this periodic rotation adds measurable latency spikes at P99.

The combination caused P99 latency to spike from ~10 ms (3.3.2) to ~40 ms (3.6.2), with partial recovery in 3.9.2 (~16 ms).

**References:**
- [KAFKA-20342](https://issues.apache.org/jira/browse/KAFKA-20342) — Kafka JIRA issue tracking this regression (closed as "Not A Problem")
- [spring-kafka#4358](https://github.com/spring-projects/spring-kafka/issues/4358) — Spring Kafka issue

---

## Test Environment

- **Kafka brokers**: 3-node cluster via Docker Compose (`confluentinc/cp-kafka:7.3.0`, Kafka 3.3.x equivalent)
- **Replication factor**: 3, `min.insync.replicas=2`
- **Message rate**: 100 messages/second
- **Message size**: 1 KB
- **Test duration**: 60 seconds (6,000 total messages per run)
- **Metrics**: Micrometer + Prometheus, scraped after test completion
- **Host**: macOS, Java 21

---

## Test Results

All runs use `acks=all` and `enable.idempotence=true` unless stated otherwise. The kafka-clients version is pinned via Gradle dependency exclusion in `build.gradle`.

Percentiles are derived from Prometheus histogram buckets (Micrometer `publishPercentileHistogram()`).

### Phase 1 — Baseline: Simulating Pre- and Post-Upgrade Configs

These runs used kafka-clients 3.9.2 (the post-upgrade version) to isolate the effect of configuration changes vs library version changes.

| Run | acks | idempotence | Avg | P95 | P99 | Max |
|-----|------|------------|-----|-----|-----|-----|
| 1. acks=1, idempotence=false *(old prod equivalent)* | 1 | false | 2.3 ms | ~4 ms | ~10 ms | 260 ms |
| 2. acks=all, idempotence=false | all | false | 3.7 ms | ~6.7 ms | ~22 ms | 356 ms |
| 3. acks=all, idempotence=true *(new prod defaults)* | all | true | 4.2 ms | ~6.3 ms | ~16 ms | 401 ms |

> **Finding**: Production logs confirmed both before and after the Spring Boot upgrade used identical configs (`acks=all`, `idempotence=true`). Configuration was not the root cause.

---

### Phase 2 — Version Bisection: Isolating the kafka-clients Regression

| Run | kafka-clients | Avg | P95 | P99 | Max |
|-----|--------------|-----|-----|-----|-----|
| 4. Pre-upgrade (3.3.2) | **3.3.2** | **3.8 ms** | **5.5 ms** | **~10 ms** | — |
| 5. Regression introduced | **3.6.2** | 4.4 ms | 6.1 ms | **~40 ms** | 293 ms |
| 6. Post-upgrade defaults | **3.9.2** | 4.2 ms | 6.3 ms | ~16 ms | 401 ms |

All runs: `acks=all`, `enable.idempotence=true`, no extra tuning.

> **Finding**: The P99 regression was introduced in kafka-clients **3.6.2** via KIP-866. kafka-clients 3.9.2 partially recovered but P99 remains ~60% higher than 3.3.2. Average and P95 latencies are comparable across all three versions — the regression is in tail latency only.

---

### Phase 3 — Fix: Metrics Sample Window Tuning

Tuning `metrics.sample.window.ms` on kafka-clients 3.9.2 reduces the frequency and cost of sample window rotation on the Sender thread.

| Run | kafka-clients | Config | Avg | P95 | P99 | Max |
|-----|--------------|--------|-----|-----|-----|-----|
| 4. Pre-upgrade baseline | 3.3.2 | defaults | 3.8 ms | 5.5 ms | ~10 ms | — |
| 6. Post-upgrade defaults | 3.9.2 | defaults | 4.2 ms | 6.3 ms | ~16 ms | 401 ms |
| 7. Metrics tuned | **3.9.2** | `metrics.sample.window.ms=50000` | **3.4 ms** | **5.5 ms** | **~13 ms** | 243 ms |

> **Finding**: A single property change matches 3.3.2 at P95 and achieves **better** avg latency (3.4 ms vs 3.8 ms). P99 improves from ~16 ms to ~13 ms — not identical to 3.3.2 (~10 ms), but close.

---

### Phase 4 — Warning: Aggressive Metrics Suppression

Setting a very long window with a single sample to try to eliminate all metrics overhead:

```properties
kafka.producer.metrics.sample.window.ms=3600000
kafka.producer.metrics.num.samples=1
```

| Run | kafka-clients | Config | Avg | P95 | P99 | Max |
|-----|--------------|--------|-----|-----|-----|-----|
| 8. Single sample window | 3.9.2 | `num.samples=1` + 3600s | 6.8 ms | ~10 ms | **~201 ms** | **974 ms** |

> **Warning**: `metrics.num.samples=1` creates a single non-expiring window that accumulates data indefinitely. Periodic evaluation cost grows without bound, making latency progressively worse over time. **Never set `metrics.num.samples=1` in production.**

---

## Recommendations

### Option A — Downgrade kafka-clients (quick rollback)

Pin `kafka-clients` to `3.3.2` in `build.gradle`. Tradeoff: lose 3.6+ security patches.

```groovy
implementation('org.springframework.kafka:spring-kafka') {
    exclude group: 'org.apache.kafka', module: 'kafka-clients'
}
implementation 'org.apache.kafka:kafka-clients:3.3.2'
```

### Option B — Stay on 3.9.2 with metrics tuning (recommended)

Add one property to your Kafka producer configuration:

```properties
kafka.producer.metrics.sample.window.ms=50000
```

This matches pre-upgrade P95 (5.5 ms) with better avg latency (3.4 ms vs 3.8 ms). For continuous-load production environments, a 50s window means ~72 rotations/hour vs ~120 with the 30s default — significantly less Sender thread overhead.

### What NOT to do

| Setting | Reason |
|---------|--------|
| `metrics.num.samples=1` | Non-expiring window → unbounded accumulation → P99 degrades to 200 ms+ |
| `metrics.sample.window.ms` very short (< 10s) | More frequent rotation increases Sender thread overhead |

---

## Project Structure

```
.
├── docker-compose.yml                  # 3-broker Kafka cluster (cp-kafka:7.3.0)
├── build.gradle                        # kafkaVersion controls which client is tested
└── src/main/
    ├── java/com/example/kafka/latency/
    │   ├── KafkaLatencyTestApplication.java
    │   ├── configuration/
    │   │   └── KafkaProducerConfiguration.java   # Producer config with @Value overrides
    │   ├── controller/
    │   │   └── TestController.java               # POST /api/test/start
    │   └── service/
    │       └── LatencyTestService.java           # Send loop + Micrometer timer
    └── resources/
        ├── application.properties               # Base config (bootstrap servers, topic, rate)
        ├── application-old.properties           # acks=1, idempotence=false
        └── application-new.properties           # acks=all, idempotence=true + metrics tuning
```

---

## How to Run

### Prerequisites

- Java 21
- Docker + Docker Compose
- Gradle (or use the included wrapper `./gradlew`)

### 1. Start Kafka

```bash
docker compose up -d
```

Wait for all brokers to become healthy:

```bash
docker compose ps
```

### 2. Build

```bash
./gradlew clean build
```

To test a specific kafka-clients version, edit `kafkaVersion` in `build.gradle`:

```groovy
ext {
    kafkaVersion = '3.9.2'   // options: '3.3.2', '3.6.2', '3.9.2'
}
```

Then rebuild with `./gradlew clean build`.

### 3. Run with a profile

```bash
# New defaults with metrics tuning (recommended config)
./gradlew bootRun --args='--spring.profiles.active=new'

# Old config equivalent (acks=1, idempotence=false)
./gradlew bootRun --args='--spring.profiles.active=old'

# No profile — base defaults only
./gradlew bootRun
```

Or run the JAR directly:

```bash
java -jar build/libs/kafka-latency-test-1.0.0.jar --spring.profiles.active=new
```

### 4. Trigger a test

```bash
curl -X POST "http://localhost:8080/api/test/start?duration=60&rate=100"
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `duration` | 60 | Test duration in seconds |
| `rate` | 100 | Messages per second |

### 5. Collect metrics

After the test completes, scrape Prometheus:

```bash
curl http://localhost:8081/actuator/prometheus | grep kafka_producer_latency
```

Key metrics:

| Metric | Description |
|--------|-------------|
| `kafka_producer_latency_seconds_count` | Total messages sent |
| `kafka_producer_latency_seconds_sum` | Sum of all latencies (divide by count for avg) |
| `kafka_producer_latency_seconds_max` | Maximum observed latency |
| `kafka_producer_latency_seconds_bucket{le="..."}` | Histogram buckets for percentile calculation |

### 6. Tear down

```bash
docker compose down
```

---

## Configuration Reference

All producer overrides are read via `@Value` in `KafkaProducerConfiguration`. Properties set to `null` fall through to Kafka's built-in defaults.

| Property | Kafka Default | Notes |
|----------|--------------|-------|
| `kafka.producer.enable.idempotence` | true | Set `false` to simulate pre-upgrade behavior |
| `kafka.producer.acks` | all | Set `1` for acks=1 testing |
| `kafka.producer.metrics.sample.window.ms` | 30000 | **Recommended: 50000** |
| `kafka.producer.metrics.num.samples` | 2 | **Do not set to 1** |
| `kafka.producer.metadata.max.age.ms` | 300000 | Metadata refresh interval |
| `kafka.producer.connections.max.idle.ms` | 540000 | Idle connection cleanup |

---

## Known Issue

[KAFKA-20342](https://issues.apache.org/jira/browse/KAFKA-20342) — The Kafka project closed this as "Not A Problem". The idempotence validation overhead is considered intentional; applications are expected to tune metrics configuration if latency is sensitive.
