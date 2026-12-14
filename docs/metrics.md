# FlashCart — Prometheus Metrics & PromQL Reference (`docs/metrics.md`)

All FlashCart services expose Spring Boot Actuator health and Prometheus scrape endpoints:
- `GET /actuator/health`
- `GET /actuator/prometheus`

All custom metrics enforce **low-cardinality tags** (bounded enums/booleans only—never user IDs, product UUIDs, or search terms).

---

## 1. `cart-service` (Port `8083`) — Headline Cache Metrics

### Exposed Metrics

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `cart_catalog_cache_requests_total` | Counter | `outcome` (`hit`, `negative_hit`, `miss`, `not_found`, `error`, `stale_fallback`) | Mutually exclusive catalog snapshot cache outcomes: `hit` = positive JSON snapshot served from Redis; `negative_hit` = 10s negative 404 sentinel served from Redis on `GET /cart`; `miss` = origin fetch `200 OK` from `catalog-service`; `not_found` = origin fetch authoritative `404` from `catalog-service`; `error` = `catalog-service` `5xx`/timeout/network failure (never cached); `stale_fallback` = bounded last-known-good (`cart:product:lkg:{id}`, 15m max staleness) snapshot served with `stale: true` on `GET /cart` reads only when catalog fails or breaker is open (never used on mutations or checkout). **Single-flight coalescing semantics:** when N concurrent misses for the same `productId` coalesce behind one in-flight `CompletableFuture`, only the single leader records `miss`/`not_found`/`error` (1 origin outcome per actual HTTP call to `catalog-service`, preventing inflated miss counts during traffic bursts). |
| `cart_catalog_cache_hit_ratio` | Gauge | *(none)* | Process-lifetime cumulative ratio `(hit + negative_hit) / (hit + negative_hit + miss + not_found)` in `[0.0, 1.0]`. Excludes `error` so downstream outages do not distort cache efficiency. |
| `cart_operations_duration_seconds` | Timer | `operation` (`get_cart`, `add_item`, `update_item`, `remove_item`, `clear_cart`) | End-to-end latency distribution of cart operations. |

### PromQL Queries

#### 5-Minute Windowed Cache Hit Ratio (Errors Excluded)
> **Why `error` is excluded:** Infrastructure outages (`5xx`/timeouts) are availability incidents, not cache-sizing defects. Tracking them separately prevents a brief `catalog-service` blip from masquerading as a cache eviction problem.

```promql
sum(rate(cart_catalog_cache_requests_total{outcome=~"hit|negative_hit"}[5m]))
/
sum(rate(cart_catalog_cache_requests_total{outcome=~"hit|negative_hit|miss|not_found"}[5m]))
```

#### Separate Catalog Cache Error Rate (Availability Alert)
```promql
sum(rate(cart_catalog_cache_requests_total{outcome="error"}[5m]))
/
sum(rate(cart_catalog_cache_requests_total[5m]))
```

#### Cart Operation p95 Latency
```promql
histogram_quantile(0.95, sum by (le, operation) (rate(cart_operations_duration_seconds_bucket[5m])))
```

---

## 2. `search-service` (Port `8082`)

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `search_indexer_events_processed_total` | Counter | `eventType`, `outcome` (`indexed`, `conflict`, `dlt`) | Catalog Kafka events processed by `search-service`. |
| `search_indexer_es_duration_seconds` | Timer | *(none)* | Synchronous Elasticsearch index write latency. |
| `search_indexer_event_lag_seconds` | Timer | *(none)* | End-to-end lag from `EventEnvelope.occurredAt` to indexer completion. |
| `search_indexer_infrastructure_pauses_total` | Counter | *(none)* | Count of prolonged Elasticsearch outage pauses. |
| `search_query_requests_total` | Counter | `sort`, `hasQuery`, `outcome` (`success`, `error`) | Storefront `GET /search` request counts. |
| `search_query_duration_seconds` | Timer | `sort`, `hasQuery`, `outcome` | Storefront `GET /search` latency. |
| `search_reindex_jobs_total` | Counter | `outcome` (`completed`, `failed`, `rejected`) | Admin reindex job outcomes. |
| `search_reindex_duration_seconds` | Timer | `outcome` (`completed`, `failed`) | End-to-end admin reindex duration. |
| `search_reindex_documents_total` | Counter | `outcome` (`indexed`, `conflict`) | Documents processed during admin reindex backfill. |

---

## 3. `catalog-service` (Port `8081`)

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `catalog_outbox_events_recorded_total` | Counter | `eventType` | Outbox events recorded atomically with product mutations (`catalog.outbox.recorded`). |
| `catalog_outbox_events_published_total` | Counter | `eventType` | Outbox events acknowledged by Kafka broker (`acks=all`, `catalog.outbox.published`). |
| `catalog_outbox_publish_failures_total` | Counter | `eventType` | Outbox relay publish timeouts/errors left pending for retry (`catalog.outbox.publish.failed`). |
| `outbox_pending_events` | Gauge | *(none)* | Standardized unpublished outbox queue depth exposed by `outbox-starter` (alongside legacy `catalog_outbox_pending`). |

---

## 4. `inventory-service` (Port `8084`)

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `inventory_reservations_total` | Counter | `action` (`reserve`, `confirm`, `release`), `outcome` (`success`, `replayed`, `insufficient_stock`, `conflict`, `expired`, `not_found`, `error`) | Inventory reservation API operation outcomes. |
| `inventory_reservation_duration_seconds` | Timer | `action` (`reserve`, `confirm`, `release`) | Latency distribution of reservation API operations. |
| `inventory_reservations_expired_total` | Counter | *(none)* | Total `HELD` reservation rows transitioned to `EXPIRED` and returned to available stock by the scheduled expiry sweeper. Incremented **strictly post-commit** so rolled-back batches never inflate the counter. |

### PromQL Queries

#### Reservation Expiry Rate (Reservations/sec)
```promql
rate(inventory_reservations_expired_total[5m])
```

#### Out-of-Stock Rejection Ratio
```promql
sum(rate(inventory_reservations_total{action="reserve",outcome="insufficient_stock"}[5m]))
/
sum(rate(inventory_reservations_total{action="reserve"}[5m]))
```

---

## 5. `order-service` (Port `8085`)

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `order_operations_total` | Counter | `action` (`create`, `get`, `list`), `outcome` (`success`, `replayed`, `conflict`, `validation_error`, `not_found`, `catalog_error`, `error`) | Order REST operation counts by action and outcome. |
| `order_operation_duration_seconds` | Timer | `action` (`create`, `get`, `list`) | End-to-end latency distribution of order operations. |
| `outbox_pending_events` | Gauge | *(none)* | Standardized unpublished outbox queue depth exposed by `outbox-starter`. |
| `outbox_oldest_pending_age_seconds` | Gauge | *(none)* | Age in seconds of the oldest unpublished outbox row. |
| `order_outbox_published_total` | Counter | `eventType` | Order outbox events acknowledged by Kafka (`order.events.v1`, `inventory.commands.v1`, `payment.commands.v1`), incremented strictly post-commit. |
| `order_outbox_publish_failed_total` | Counter | `eventType` | Order outbox relay publish failures left pending for retry. |
| `saga_started_total` | Counter | *(none)* | Total checkout sagas initiated atomically with `POST /orders`. |
| `saga_completed_total` | Counter | `outcome` (`confirmed`, `failed`, `manual_intervention`) | Checkout sagas reaching terminal state. |
| `saga_step_retries_total` | Counter | `step` | Step retry attempts triggered by the Saga watchdog or retryable compensation failures. |
| `saga_compensations_total` | Counter | `step`, `outcome` (`started`, `succeeded`, `failed`, `timeout_defensive`, `timeout_confirm`, `defensive_late_capture`) | Compensation actions initiated and resolved by `SagaOrchestrator`. |
| `saga_manual_intervention_total` | Counter | `step` | Unresolved compensation or payment-timeout escalations requiring operator intervention. |
| `order_dlt_replay_jobs_total` | Counter | `dltTopic`, `dryRun`, `outcome` (`dry_run`, `completed`, `partial_failure`, `failed`) | Total protected DLT replay jobs previewed or executed via `/admin/dlt/replay`. |
| `order_dlt_replay_records_total` | Counter | `dltTopic`, `outcome` (`previewed`, `published`, `skipped_malformed`, `skipped_max_replays`, `failed`) | Per-record DLT replay outcomes persisted to `dlt_replay_audit_item`. |
| `order_dlt_replay_duration_seconds` | Timer | `dltTopic` | End-to-end duration of DLT replay jobs. |

### PromQL Queries

#### Order Creation p95 Latency
```promql
histogram_quantile(0.95, sum by (le) (rate(order_operation_duration_seconds_bucket{action="create"}[5m])))
```

#### Order Creation Conflict / Price-Drift Rate
```promql
sum(rate(order_operations_total{action="create",outcome="conflict"}[5m]))
/
sum(rate(order_operations_total{action="create"}[5m]))
```

#### Checkout Saga Completion Success Ratio
```promql
sum(rate(saga_completed_total{outcome="confirmed"}[5m]))
/
sum(rate(saga_completed_total[5m]))
```

#### Unresolved Manual Intervention Alert (Any Increment Over 5m)
```promql
sum(increase(saga_manual_intervention_total[5m])) > 0
```

---

## 6. `payment-service` (Port `8086`)

### Core Payment & Reconciliation Metrics

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `payment_charges_total` | Counter | `result` (`captured`, `declined`, `unknown`, `replayed`, `conflict`, `error`) | Total payment charge outcomes by result. |
| `payment_duplicate_prevented_total` | Counter | *(none)* | Duplicate concurrent or sequential charge/refund requests intercepted before calling the gateway. |
| `payment_reconciliation_outcomes_total` | Counter | `type` (`charge`, `refund`), `outcome` (`captured`, `declined`, `refunded`, `not_found_declined`, `failed_retry`) | Reconciliation resolution outcomes for `UNKNOWN` and abandoned `INITIATED` records. |
| `payment_unknown_pending` | Gauge | *(none)* | Current count of payments in `UNKNOWN` status awaiting reconciliation. |
| `outbox_pending_events` | Gauge | *(none)* | Standardized unpublished outbox queue depth exposed by `outbox-starter`. |
| `payment_outbox_published_total` | Counter | `eventType` | Payment outbox events acknowledged by Kafka (`payment.events.v1`), incremented strictly post-commit. |

### Simulated Gateway Metrics (`sim-gateway` Profile Only)

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `sim_gateway_http_requests_total` | Counter | `operation` (`charge`, `refund`, `lookup_charge`, `lookup_refund`), `outcome` (`captured`, `declined`, `completed`, `failed`, `replayed`, `timeout_after_commit`, `server_error`, `found`, `not_found`, `invalid_request`) | Total HTTP request attempts received by `/sim-gateway/**` (includes replays, lookups, and pre-commit `503`s). |
| `sim_gateway_financial_operations_total` | Counter | `operation` (`charge`, `refund`), `status` (`captured`, `declined`, `completed`, `failed`) | Total durable financial operations committed in PostgreSQL (`sim_gateway_charge` / `sim_gateway_refund`). Incremented **strictly once** per committed new row (never on replays or pre-commit failures). |

---

## 7. Shared Kafka Consumer Reliability (`messaging-starter`)

Auto-configured across `inventory-service`, `order-service`, `payment-service`, and `search-service`.

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `messaging_consumer_records_total` | Counter | `topic`, `outcome` (`processed`, `dlt`, `error`) | Total Kafka consumer records handled per source topic and outcome. |
| `messaging_consumer_duration_seconds` | Timer | `topic` | Per-record processing latency measured by `RecordInterceptor`. |
| `messaging_consumer_retries_total` | Counter | `topic` | Retryable failed delivery attempts scheduled before recovery or outage pause (`1s -> 2s -> 4s` default backoff). |
| `messaging_consumer_dlt_total` | Counter | `topic`, `dltTopic` | Poison/non-retryable records confirmed published to DLT via synchronous `.get()`. Never incremented when DLT publication fails. |
| `messaging_consumer_outage_pauses_total` | Counter | `listener` | Listener container pauses triggered by prolonged downstream infrastructure outages (PostgreSQL or Elasticsearch) without evicting healthy records to DLT. |
| `messaging_consumer_lag_seconds` | Timer | `topic` | End-to-end record age (`now - record.timestamp`) observed when processed by the consumer. |
| `kafka_consumer_fetch_manager_records_lag_max` | Gauge | `client_id`, `kafka_version` | Native Kafka consumer client lag exported automatically via `MicrometerConsumerListener`. |

### PromQL Queries

#### Kafka Poison-Message DLT Rate (Alert on Any Increase)
```promql
sum by (topic, dltTopic) (increase(messaging_consumer_dlt_total[5m])) > 0
```

#### Consumer Processing p95 Latency by Topic
```promql
histogram_quantile(0.95, sum by (le, topic) (rate(messaging_consumer_duration_seconds_bucket[5m])))
```

#### Consumer Outage Pause Alert
```promql
sum by (listener) (increase(messaging_consumer_outage_pauses_total[5m])) > 0
```

---

## 8. `api-gateway` (Port `8080`)

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `gateway_blocked_requests_total` | Counter | `category` (`internal`, `admin`, `payment`, `inventory`, `actuator`) | Requests blocked at the public gateway edge with `403 Forbidden` `ProblemDetail`. |
| `gateway_downstream_errors_total` | Counter | `status` (`502`, `503`, `504`) | Downstream connectivity, unavailability, or timeout failures translated to RFC 7807 `ProblemDetail`. |
| `gateway_rate_limited_total` | Counter | `route` | Requests rejected with `429 Too Many Requests` (`Retry-After` + `ProblemDetail`) by the Redis token-bucket rate limiter. |
| `gateway_rate_limiter_errors_total` | Counter | `route`, `action` (`fail_closed`, `fail_open`) | Redis rate-limiter connectivity/timeout errors by route and outage handling action. |
| `spring_cloud_gateway_requests_seconds` | Timer | `routeId`, `status`, `outcome` | Built-in reactive Spring Cloud Gateway route latency and status histogram. |

### PromQL Queries

#### Rate-Limited Requests per Route (5m Rate)
```promql
sum by (route) (rate(gateway_rate_limited_total[5m]))
```

#### Rate-Limiter Redis Failure Alert (Any Fail-Closed or Fail-Open Error)
```promql
sum by (route, action) (increase(gateway_rate_limiter_errors_total[5m])) > 0
```

---

## 9. Inter-Service Resilience4j Metrics (`cart-service`, `order-service`)

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `resilience4j_circuitbreaker_state` | Gauge | `name` (`catalogClient`), `state` (`closed`, `open`, `half_open`, ...) | Current circuit-breaker state (`1` = active state). |
| `resilience4j_circuitbreaker_failure_rate` | Gauge | `name` (`catalogClient`) | Transient failure rate percentage over the 20-call count-based sliding window (excludes business `404`/`422`). |
| `resilience4j_retry_calls_total` | Counter | `name` (`catalogClient`), `kind` (`successful_without_retry`, `successful_with_retry`, `failed_without_retry`, `failed_with_retry`) | Retry outcomes across max 3 attempts with exponential backoff + jitter. |
| `resilience4j_bulkhead_available_concurrent_calls` | Gauge | `name` (`catalogClient`) | Remaining concurrent call permits (out of `25` max per service instance). |

### PromQL Queries

#### Open Circuit Breaker Alert
```promql
resilience4j_circuitbreaker_state{name="catalogClient",state="open"} == 1
```

#### Stale Cart Fallback Rate (`GET /cart` Only)
```promql
rate(cart_catalog_cache_requests_total{outcome="stale_fallback"}[5m])
```

---

## 10. Order Tracking & SSE Streaming Metrics (`order-service`)

| Prometheus Metric | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `order_operations_total` | Counter | `action` (`status`, `timeline`, ...), `outcome` (`success`, `not_modified`, `not_found`, ...) | Low-cardinality counters for customer tracking (`200`/`304`/`404`) and admin timeline lookups. |
| `order_sse_active_connections` | Gauge | *(none)* | Current number of active SSE emitters held on this `order-service` instance. |
| `order_sse_connections_total` | Counter | `outcome` (`opened`, `rejected_user_order_limit`, `rejected_user_limit`, `rejected_global_limit`, `closed_completed`, `closed_timeout`, `closed_error`, `closed_slow_client`) | Lifecycle transitions and capacity/limit rejections for `GET /orders/{id}/events`. |
| `order_sse_events_sent_total` | Counter | `kind` (`replay`, `live`, `heartbeat`) | Total SSE frames written by delivery path (`replay` from `order_status_history`, `live` post-commit, or `15s` `: heartbeat`). |

### PromQL Queries

#### Active SSE Connections per Instance
```promql
order_sse_active_connections
```

#### SSE Slow-Client Evictions & Connection-Limit Rejections (5m Rate)
```promql
sum by (outcome) (rate(order_sse_connections_total{outcome=~"rejected_.*|closed_slow_client"}[5m]))
```

---

## 11. Local Prometheus & Grafana Observability Stack (`observability` Profile)

- **Start:** `make up-obs` (starts `prom/prometheus:v3.2.1` on `http://127.0.0.1:9090` and `grafana/grafana:11.5.2` on `http://127.0.0.1:3001`, default local dev login `admin`/`admin`).
- **Stop (preserving core infra):** `make down-obs`.
- **Consistent Labels & Bounded Histograms:** All 7 services configure `management.metrics.tags.application: ${spring.application.name}` and 9 explicit SLO histogram buckets (`10ms, 25ms, 50ms, 100ms, 250ms, 500ms, 1s, 2500ms, 5s`) on `http.server.requests` (plus `spring.cloud.gateway.requests` on `api-gateway`), avoiding 60+ default histogram buckets.
- **Auto-Provisioned Dashboards (`FlashCart` folder):**
  1. `FlashCart — Overview` (`infra/grafana/dashboards/01-overview.json`)
  2. `FlashCart — Orders & Saga` (`infra/grafana/dashboards/02-orders-saga.json`)
  3. `FlashCart — Cache & Inventory` (`infra/grafana/dashboards/03-cache-inventory.json`)
  4. `FlashCart — Kafka & Outbox` (`infra/grafana/dashboards/04-kafka-outbox.json`)
  5. `FlashCart — Resilience` (`infra/grafana/dashboards/05-resilience.json`)
