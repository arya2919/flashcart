# Phase 11.2 — Distributed Tracing with Micrometer Tracing, OpenTelemetry & OTLP

**Status:** Completed (Verified live with single 21-span Jaeger trace across all 5 checkout services + outbox/Kafka async boundaries)  
**Scope:** Parent `pom.xml`, `outbox-starter`, `messaging-starter`, all 7 services (`8080–8086`), `infra/docker-compose.yml`, `infra/grafana/provisioning/`, and `Makefile`

---

## 1. Why Distributed Tracing Across Synchronous & Asynchronous Boundaries?

In FlashCart, a single `POST /api/orders` crosses **5 services, 3 PostgreSQL databases, 1 Redis cache, 4 Kafka topics, and 3 transactional outbox relays**. Metrics show *how fast* or *how often* failures happen, and logs show *what* happened inside one service, but only distributed tracing reconstructs the **single end-to-end causal timeline (critical path)** from `api-gateway` -> `order-service` -> `catalog-service` -> `outbox_event` -> `inventory-service` -> `payment-service` -> `/sim-gateway` -> `order-service` `CONFIRMED`.

---

## 2. Backend Selection: Jaeger v2 vs. Grafana Tempo (`arm64`)

| Criterion | **Jaeger v2 (`jaegertracing/jaeger:2.4.0`) — Recommended** | Grafana Tempo |
| :--- | :--- | :--- |
| **Apple Silicon (`arm64`)** | Native multi-arch `linux/arm64` + `linux/amd64` | Native `linux/arm64` + `linux/amd64` |
| **OTLP Ingestion** | Built-in OTLP/HTTP (`:4318`) and OTLP/gRPC (`:4317`) | Built-in OTLP/HTTP (`:4318`) and OTLP/gRPC (`:4317`) |
| **UI & Developer Ergonomics** | Built-in standalone trace/critical-path UI (`:16686`) **and** Grafana Jaeger datasource | Grafana-only (no standalone UI) |
| **Local Storage & Memory** | Zero-config bounded in-memory ring buffer (`mem_limit: 512m`) | Requires local WAL/block storage config + compactor tuning |
| **Fit for FlashCart Local Dev** | **Best fit:** single container, native OTLP, instant critical-path view | Better suited for S3/GCS-backed cloud production |

**Compose Integration (`infra/docker-compose.yml`, `profiles: ["observability"]`):**
- Image: `jaegertracing/jaeger:2.4.0` (`mem_limit: 512m`)
- Ports (localhost-bound):
  - `127.0.0.1:${JAEGER_UI_PORT:-16686}:16686` (Jaeger UI & API)
  - `127.0.0.1:${OTLP_HTTP_PORT:-4318}:4318` (OTLP/HTTP ingest)
- Update `make up-obs` and `make down-obs` to include `jaeger` alongside `prometheus` and `grafana`.
- Auto-provision a `Jaeger` datasource (`http://jaeger:16686`) in Grafana (`infra/grafana/provisioning/datasources/jaeger.yml`).

---

## 3. End-to-End W3C Trace Context Propagation Design

```mermaid
sequenceDiagram
    participant GW as api-gateway (WebFlux)
    participant ORD as order-service
    participant CAT as catalog-service
    participant OBX as outbox_event (DB + Relay)
    participant KFK as Kafka
    participant INV as inventory-service
    participant PAY as payment-service

    GW->>ORD: POST /orders (W3C traceparent injected by Reactor Netty)
    ORD->>CAT: GET /products/{id} (RestClient.Builder injects traceparent)
    ORD->>OBX: INSERT outbox_event (..., traceparent, tracestate) [TX commit]
    Note over OBX: Async boundary — separate OutboxRelayScheduler thread
    OBX->>KFK: ProducerRecord + traceparent header (child PRODUCER span)
    KFK->>INV: Consumer extracts traceparent (CONSUMER span, tag orderId)
    INV->>OBX: INSERT reply outbox_event (new traceparent) -> Kafka -> ORD
    ORD->>OBX: INSERT ChargePayment outbox_event -> Kafka -> PAY
    PAY->>PAY: POST /sim-gateway/charges (RestClient.Builder propagates traceparent)
```

### 3.1 Synchronous HTTP Propagation (Codebase Audit Findings)
- **`api-gateway` (Reactive WebFlux):** Add `io.micrometer:context-propagation` and `spring.reactor.context-propagation: auto` so Reactor Netty propagates W3C `traceparent` across filters and downstream HTTP calls and populates `traceId`/`spanId` in logs.
- **`cart-service` (`RestCatalogClient`):** Already injects Spring Boot's auto-configured `RestClient.Builder` (auto-instrumented).
- **`order-service` (`CatalogClient`) & `payment-service` (`PaymentGatewayClient`):** Audit found both currently call `RestClient.builder()` directly, which bypasses Spring Boot's `ObservationRegistry` and breaks HTTP trace propagation! Update both to inject Spring Boot's `RestClient.Builder` so W3C `traceparent` is automatically injected on `order -> catalog` and `payment -> /sim-gateway` calls.

### 3.2 Durable Propagation Across the Transactional Outbox (`outbox-starter`)
Because `OutboxRelayScheduler` runs asynchronously on a separate thread after the originating transaction commits, in-memory thread-local trace context is gone by the time Kafka publishing runs.
1. **Flyway Migrations (4 outbox services):** Add nullable `traceparent VARCHAR(128) NULL` and `tracestate VARCHAR(512) NULL` columns to `outbox_event` in `catalog-service`, `inventory-service`, `order-service`, and `payment-service` (nullable so existing rows remain 100% compatible).
2. **`OutboxRecord` & `OutboxTraceContext` (`outbox-starter`):**
   - Extend `OutboxRecord` with optional `traceparent` and `tracestate` fields (keeping backwards-compatible 6-arg constructor).
   - Provide `OutboxTraceContext` helper (injectable via `ObjectProvider<Tracer>` + `ObjectProvider<Propagator>`) to capture current W3C `traceparent`/`tracestate` when inserting into `outbox_event`.
   - In `OutboxRelayProcessor`: when `event.traceparent()` is present, extract the stored W3C context, start a child `PRODUCER` span (`outbox.publish`) tagged with `flashcart.aggregate_id` and `flashcart.event_type`, inject the child span's W3C `traceparent`/`tracestate` into the `ProducerRecord` headers, and end the span on completion/failure.

### 3.3 Kafka Consumer Propagation & Saga Correlation (`messaging-starter` + Saga Participants)
- In `MessagingKafkaFactoryBuilder` (`messaging-starter`), enable Spring Kafka's built-in Micrometer observation (`factory.getContainerProperties().setObservationEnabled(true)`), which automatically extracts W3C `traceparent`/`tracestate` from Kafka record headers, starts a child `CONSUMER` span, and binds `traceId`/`spanId` into SLF4J MDC for the entire listener execution.
- Tag active spans in `SagaOrchestrator`, `InventorySagaListener`, and `PaymentSagaListener` with `flashcart.order_id`, `flashcart.correlation_id`, and `flashcart.saga_step` (never payloads, tokens, or PII).

### 3.4 Structured Logs, Sampling, Bounded Queues & Security
- **Structured Logs (all 7 services):** Standardize `logging.pattern.level: "%5p [${spring.application.name:},%X{traceId:-},%X{spanId:-},%X{requestId:-}]"`.
- **Configurable 100% Local Sampling:** `management.tracing.sampling.probability: ${TRACING_SAMPLING_PROBABILITY:1.0}` (100% locally, tunable in production).
- **Bounded Exporter & Failure Isolation:** Configure OpenTelemetry `BatchSpanProcessor` (`maxQueueSize=2048`, `maxExportBatchSize=512`, `scheduleDelay=2s`, `exporterTimeout=2s`) and `management.otlp.tracing.timeout: 2s`. If Jaeger is down or unreachable, spans are dropped asynchronously without blocking or failing business endpoints or Kafka consumers.
- **No Sensitive Data:** Never attach `Authorization`, `X-Admin-Token`, `X-Internal-Token`, request/response bodies, or payment details to span attributes.

---

## 4. File List

### Added Files
1. `outbox-starter/src/main/java/com/flashcart/outbox/OutboxTraceContext.java` — captures W3C `traceparent`/`tracestate` on write and wraps `OutboxRelayProcessor` publish in a child `PRODUCER` span injecting W3C Kafka headers.
2. `catalog-service/src/main/resources/db/migration/V4__add_outbox_trace_context.sql`
3. `inventory-service/src/main/resources/db/migration/V3__add_outbox_trace_context.sql`
4. `order-service/src/main/resources/db/migration/V5__add_outbox_trace_context.sql`
5. `payment-service/src/main/resources/db/migration/V4__add_outbox_trace_context.sql`
6. `infra/grafana/provisioning/datasources/jaeger.yml` — auto-provisioned Jaeger datasource in Grafana.
7. `outbox-starter/src/test/java/com/flashcart/outbox/OutboxTracePropagationTest.java` — verifies W3C `traceparent` capture, child producer span creation, and Kafka header injection across async outbox relay.
8. `order-service/src/test/java/com/flashcart/order/TracingPropagationAndIsolationTest.java` — verifies W3C propagation across HTTP + `outbox_event` persistence, MDC `traceId`/`spanId` presence, and business operation success when OTLP endpoint is unreachable (`127.0.0.1:1`).

### Modified Files
1. `pom.xml` (parent) + service `pom.xml` files — add `micrometer-tracing-bridge-otel`, `opentelemetry-exporter-otlp` (and `io.micrometer:context-propagation` on `api-gateway`).
2. `outbox-starter`: `OutboxRecord.java`, `OutboxRelayProcessor.java`, `OutboxAutoConfiguration.java`, `JdbcOutboxStore.java`.
3. `messaging-starter`: `MessagingKafkaFactoryBuilder.java` (`setObservationEnabled(true)`).
4. `order-service`: `CatalogClient.java` (inject `RestClient.Builder`), `OrderJdbcRepository.java` (persist `traceparent`/`tracestate`), `SagaOrchestrator.java` (tag `flashcart.order_id` / `flashcart.correlation_id`).
5. `payment-service`: `PaymentGatewayClient.java` (inject `RestClient.Builder`), `PaymentRepository.java` / `PaymentSagaListener.java` (persist `traceparent`/`tracestate` & tag `flashcart.order_id`).
6. `inventory-service`: `InventoryRepository.java` / `InventorySagaListener.java` (persist `traceparent`/`tracestate` & tag `flashcart.order_id`).
7. `catalog-service`: `CatalogOutboxRepository.java` (or outbox insert site — persist `traceparent`/`tracestate`).
8. All 7 `application.yml` files — OTLP endpoint, `1.0` configurable sampling, `logging.pattern.level` with `traceId`/`spanId`, bounded batch exporter settings, and `spring.reactor.context-propagation: auto` on `api-gateway`.
9. `infra/docker-compose.yml`, `Makefile`, `.env.example`, `.env` — add `jaeger` (`jaegertracing/jaeger:2.4.0`, `512m`) under `observability` profile.

---

## 5. Verification & Acceptance Plan

1. **Focused tests:**
   - `OutboxTracePropagationTest` (`outbox-starter`) — async outbox capture + Kafka `traceparent` header propagation.
   - `TracingPropagationAndIsolationTest` (`order-service`) — HTTP/outbox propagation + exporter-down isolation (unreachable OTLP port does not break `POST /orders`).
   - Affected-module verification on modified starters/services.
2. **Live End-to-End Trace Acceptance:**
   - Start `make up-obs` (Prometheus + Grafana + Jaeger) and all 7 local services.
   - Execute `tools/e2e/place-order.sh --user-id trace-user --quantity 1`.
   - Query Jaeger API (`http://127.0.0.1:16686/api/traces?service=api-gateway&limit=5`) and verify a **single connected traceId** spanning `api-gateway` -> `order-service` -> `catalog-service` -> `inventory-service` -> `payment-service` (with `orderId` tags, span durations, and critical-path breakdown), plus structured log lines containing matching `traceId` and `spanId`.
   - Stop temporary services and `make down-obs` cleanly.
