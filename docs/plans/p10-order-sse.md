# Phase 10.2 — Order Status Streaming via Server-Sent Events (`GET /orders/{id}/events`)

**Status:** Completed (Verified via `api-gateway` and `order-service` affected-module suites)  
**Scope:** `order-service` (port `8085`) and `api-gateway` (port `8080`)  
**Prerequisites:** `docs/plans/p10-order-tracking.md` (`GET /orders/{id}/status` and `GET /orders/{id}/timeline` verified)

---

## 1. Why SSE for Order Tracking?

After `POST /orders` returns `202 Accepted`, the checkout Saga progresses asynchronously across `inventory-service` and `payment-service` over 0.2–10 seconds. Polling `GET /orders/{id}/status` with `ETag` (Prompt 10.1) is a reliable baseline, but introduces polling-interval latency and repeated PostgreSQL queries even when nothing has changed.

### Transport Comparison: SSE vs. WebSockets vs. HTTP Polling

| Dimension | HTTP Polling + `ETag` (Prompt 10.1) | Server-Sent Events (`GET /orders/{id}/events`) | WebSockets |
| :--- | :--- | :--- | :--- |
| **Directionality** | Client-initiated request/response | **Unidirectional server -> client push** | Full-duplex bidirectional |
| **Protocol & Proxies** | Standard HTTP | **Standard HTTP (`text/event-stream`)**; no protocol upgrade | Requires HTTP `101 Switching Protocols` upgrade |
| **Reconnect & Replay** | Manual client loop + `If-None-Match` | **Native `EventSource` reconnect + `Last-Event-ID`** | Custom reconnect, framing, and replay protocol |
| **Latency** | Bounded by poll interval | **Sub-second push on commit** | Sub-second push |
| **Gateway / Infra Cost** | Stateless, lowest connection hold | Long-lived HTTP response; needs timeout/buffering config | Stateful upgrade + custom heartbeat/proxy config |
| **Fit for Order Tracking** | Fallback / simple clients | **Best fit** (order updates are strictly server -> client) | Overkill (client never sends messages over stream) |

---

## 2. Event Delivery Architecture Comparison

| Approach | How It Works | Pros | Cons / Multi-Replica Behavior |
| :--- | :--- | :--- | :--- |
| **1. In-Process Listeners (`AFTER_COMMIT`)** | `OrderJdbcRepository` records `event_seq` on insert and fires `TransactionSynchronization.afterCommit()` to notify local `SseEmitter` registry. | Sub-millisecond latency; zero extra broker/DB load when idle; strictly post-commit. | **Single-replica limitation:** If Replica A commits a Saga reply while the client's SSE stream is on Replica B, Replica B is not notified. |
| **2. Kafka Fan-Out** | Each `order-service` replica joins a unique ephemeral consumer group on `order.events.v1` and pushes matching orders to local emitters. | Works across multiple replicas without sticky sessions. | Adds outbox poll latency (up to `1s`); every replica reads every order event (`O(replicas * throughput)`); ephemeral consumer groups add broker metadata churn; still needs DB `event_seq` for `Last-Event-ID`. |
| **3. Database-Backed History Polling** | Background scheduler polls `order_status_history WHERE order_id = ANY(?) AND event_seq > ?` for actively watched orders. | Works across multiple replicas with zero extra infra; naturally consistent with `Last-Event-ID`. | Adds DB query load proportional to poll frequency; latency bounded by poll interval (e.g., `500ms–2s`). |

### Recommended Practical Solution for FlashCart

Use a **Durable-History + In-Process `AFTER_COMMIT` Hybrid**:
1. **Durable Source of Truth (`order_status_history.event_seq`):** Add a strictly monotonic PostgreSQL identity column `event_seq BIGINT GENERATED ALWAYS AS IDENTITY` to `order_status_history`. Every status change gets a durable, gap-safe ordering key usable as the SSE `id:` field and `Last-Event-ID` cursor.
2. **Post-Commit In-Process Push:** Every status insert inside `order-service` returns `event_seq` and registers a `TransactionSynchronization.afterCommit()` callback that dispatches the public event to local subscribers **only after PostgreSQL commits**. Rolled-back transactions never emit events.
3. **Optional Multi-Replica Upgrade Path (Explicitly Documented):** In single-replica deployments (current local/initial setup), in-process push delivers sub-millisecond updates with zero polling load. For multi-replica Kubernetes deployments without sticky sessions, either:
   - enable a lightweight **batched DB catch-up sweep** (1 query per interval for all locally watched `order_id`s), or
   - publish lightweight `orderId` wake-up signals over Redis Pub/Sub so any replica holding an emitter reads new rows from `order_status_history`.
   Both preserve the exact same `order_status_history.event_seq` contract and `Last-Event-ID` semantics.

---

## 3. Protocol, Replay & Gap-Free Handoff

### 3.1 Endpoint Contract

- **Path:** `GET /orders/{id}/events` (publicly routed via `GET /api/orders/{id}/events` on `api-gateway`)
- **Produces:** `text/event-stream`
- **Request Headers:**
  - `X-User-Id` (required; validated identically to Prompt 10.1)
  - `Last-Event-ID` (optional; non-negative integer `event_seq`; invalid values return `400 INVALID_LAST_EVENT_ID`)
- **Response Headers:**
  - `Content-Type: text/event-stream`
  - `Cache-Control: no-cache, no-transform`
  - `X-Accel-Buffering: no`
  - `Vary: X-User-Id`
- **Authorization First:** Verify `orders WHERE id = ? AND user_id = ?` **before** checking connection limits or creating an `SseEmitter`. Unknown or unauthorized orders return `404 ORDER_NOT_FOUND` (`ProblemDetail`).

### 3.2 SSE Wire Format

- **Status event:**
  ```text
  id: 42
  event: order-status
  data: {"orderId":"...","eventSeq":42,"status":"Processing","message":"Your order is being processed.","timestamp":"2026-12-12T05:30:00Z"}

  ```
- **Heartbeat comment (every 15s):**
  ```text
  : heartbeat

  ```
- **Public Projection Rules:**
  - Reuses `PublicOrderStatus.from(orderStatus, sagaStatus)` and `PublicOrderStatus.customerMessage(orderStatus, sagaStatus)` from Prompt 10.1.
  - Internal `reason` strings and raw internal/Saga states (`COMPENSATING_INVENTORY`, `COMPENSATING_PAYMENT`, `MANUAL_INTERVENTION`) are never exposed; unresolved compensation remains `Processing`.
  - Consecutive internal transitions mapping to the same `PublicOrderStatus` (e.g., `INVENTORY_RESERVED -> PAYMENT_PENDING -> PAID`) are collapsed per subscriber so clients do not receive duplicate `Processing` payloads, while `lastDeliveredSeq` still advances monotonically.
  - Once a terminal public status (`Confirmed` or `Cancelled`) is delivered (either via replay or live), the emitter completes cleanly instead of holding the socket open for 5 minutes.

### 3.3 Preventing Missed Events & Duplicates (Subscribe-Before-Replay)

```mermaid
sequenceDiagram
    participant C as Client (EventSource)
    participant S as OrderSseService
    participant R as OrderSseRegistry
    participant DB as PostgreSQL (order_db)
    participant TX as Saga / Order TX

    C->>S: GET /orders/{id}/events (X-User-Id, Last-Event-ID: 10)
    S->>DB: Verify ownership (orders WHERE id=? AND user_id=?)
    alt Unauthorized or missing
        S-->>C: 404 ORDER_NOT_FOUND
    end
    S->>R: Reserve connection limits & register subscriber (replayInProgress=true)
    Note over R: Live events arriving now are buffered in bounded queue (cap 32)
    par Concurrent Saga Commit
        TX->>DB: INSERT order_status_history RETURNING event_seq=12 + COMMIT
        TX->>R: afterCommit(orderId, eventSeq=12, ...)
    and Historical Replay
        S->>DB: SELECT * FROM order_status_history WHERE order_id=? AND event_seq > 10 ORDER BY event_seq ASC
        S->>DB: SELECT status FROM saga_state WHERE order_id=?
    end
    S->>C: Replay committed rows (event_seq=11, 12) & update lastDeliveredSeq=12
    S->>R: Drain buffered live queue, skipping eventSeq <= lastDeliveredSeq (12 skipped!)
    Note over S,C: Zero missed events, zero duplicates
```

---

## 4. Resource Safety, Backpressure & Lifecycle Cleanup

| Control | Default Value | Config Property | Behavior on Breach |
| :--- | :--- | :--- | :--- |
| **Connection timeout** | `300_000 ms` (5 min) | `flashcart.order.sse.timeout-ms` | `SseEmitter` times out, invokes cleanup, closes stream. |
| **Heartbeat interval** | `15_000 ms` (15 s) | `flashcart.order.sse.heartbeat-interval-ms` | Sends `: heartbeat` comment; send failure triggers immediate cleanup. |
| **Per `(userId, orderId)` limit** | `3` | `flashcart.order.sse.max-connections-per-user-order` | Returns `429 TOO_MANY_CONNECTIONS` with `Retry-After: 5`. |
| **Per `userId` limit** | `10` | `flashcart.order.sse.max-connections-per-user` | Returns `429 TOO_MANY_CONNECTIONS` with `Retry-After: 5`. |
| **Global instance limit** | `1000` | `flashcart.order.sse.max-global-connections` | Returns `503 SERVICE_UNAVAILABLE` with `Retry-After: 5`. |
| **Per-subscriber queue cap** | `32` events | `flashcart.order.sse.max-queue-size` | Slow client overflow immediately completes/closes emitter and unregisters; client catches up via `Last-Event-ID`. |
| **Dispatch isolation** | Dedicated virtual-thread executor (bounded concurrency) | `flashcart.order.sse.*` | Slow clients never block Kafka Saga listeners or Tomcat request threads. |

**Idempotent Cleanup Guarantee:**
- `SseSubscription` tracks `AtomicBoolean closed`.
- `emitter.onCompletion`, `emitter.onTimeout`, `emitter.onError`, and send/overflow failures all call `OrderSseRegistry.unregister(subscription)`.
- `unregister` executes at most once (`closed.compareAndSet(false, true)`), removes the subscription from the `orderId` set, prunes empty map buckets (`computeIfPresent`), decrements per-user-order, per-user, and global counters, and clears the subscriber's queue.

---

## 5. API Gateway Streaming Configuration

In `api-gateway`:
1. **Dedicated SSE Route (`orders-events-sse`)** registered **before** `orders-read` in `GatewayRoutesConfig`:
   - Matches `GET /api/orders/{id}/events`.
   - Sets route metadata `response-timeout` to `-1` (disabling the global `6s` `httpclient.response-timeout` for this streaming route only, while keeping `connect-timeout: 500ms` and leaving all other routes untouched at `6s`).
   - Rewrites `/api/orders/(?<id>[^/]+)/events` -> `/orders/${id}/events`.
   - Applies read rate limiting (`rl.read()`) on stream open only.
   - Adds `X-Accel-Buffering: no` and `Cache-Control: no-cache, no-transform` response headers.
   - **No automatic retries** configured on the route.
2. **CORS Headers (`api-gateway/src/main/resources/application.yml`):**
   - Add `Last-Event-ID` and `Cache-Control` to `allowedHeaders` so browser `EventSource` clients can reconnect across origins with `Last-Event-ID`.

---

## 6. Observability (Micrometer Metrics)

Extend `OrderMetrics` with low-cardinality SSE metrics:
- `order_sse_active_connections` (Gauge — current active emitters)
- `order_sse_connections_total{outcome}` (`opened`, `rejected_user_order_limit`, `rejected_user_limit`, `rejected_global_limit`, `closed_completed`, `closed_timeout`, `closed_error`, `closed_slow_client`)
- `order_sse_events_sent_total{kind}` (`replay`, `live`, `heartbeat`)

---

## 7. File List

### Added Files
1. `order-service/src/main/resources/db/migration/V4__add_order_status_history_event_seq.sql` — adds `event_seq BIGINT GENERATED ALWAYS AS IDENTITY`, unique index, and `(order_id, event_seq ASC)` composite index.
2. `order-service/src/main/java/com/flashcart/order/sse/OrderSseProperties.java` — typed `@ConfigurationProperties(prefix = "flashcart.order.sse")` for timeout, heartbeat interval, connection limits, and queue capacity.
3. `order-service/src/main/java/com/flashcart/order/sse/OrderStatusSseEvent.java` — Java `record` for the public SSE payload.
4. `order-service/src/main/java/com/flashcart/order/sse/OrderSsePublisher.java` — post-commit publisher interface / component using `TransactionSynchronization.afterCommit()`.
5. `order-service/src/main/java/com/flashcart/order/sse/OrderSseRegistry.java` — connection limit enforcement, subscriber lifecycle, bounded per-subscriber queues, serialized async dispatch, heartbeat broadcast, and idempotent cleanup.
6. `order-service/src/main/java/com/flashcart/order/sse/OrderSseService.java` — ownership verification, `Last-Event-ID` validation, subscribe-before-replay coordination, and public status projection.
7. `order-service/src/test/java/com/flashcart/order/sse/OrderSseRegistryUnitTest.java` — unit tests for connection limits (per-user-order, per-user, global), slow-client queue overflow eviction, heartbeat dispatch, duplicate `eventSeq` suppression, and cleanup of **1,000 emitters** asserting `0` active connections and `0` retained map entries.
8. `order-service/src/test/java/com/flashcart/order/OrderSseIntegrationTest.java` — PostgreSQL Testcontainers + Spring Boot integration tests covering:
   - live post-commit status updates (and rollback non-emission),
   - `Last-Event-ID` reconnect replay and duplicate prevention,
   - ownership enforcement (`404` for non-owner, `400` for invalid `Last-Event-ID`),
   - heartbeat comment delivery (with shortened test heartbeat interval),
   - connection limit rejections (`429` / `503`),
   - unresolved compensation remaining `Processing` and terminal completion.
9. `api-gateway/src/test/java/com/flashcart/gateway/GatewaySseStreamingIntegrationTest.java` — WireMock streaming test verifying `/api/orders/{id}/events` streams chunks past the global `6s` response timeout (using a shorter test global timeout like `500ms` and streaming chunks over `1.2s`), preserves `Last-Event-ID` and `text/event-stream`, sets `X-Accel-Buffering: no`, and does not retry on downstream error.

### Modified Files
1. `order-service/src/main/java/com/flashcart/order/domain/OrderStatusHistoryEntity.java` — map read-only `event_seq` column to stay aligned with Flyway schema.
2. `order-service/src/main/java/com/flashcart/order/repository/OrderJdbcRepository.java` — update `insertStatusHistory(...)` to use `RETURNING event_seq` and return `long`.
3. `order-service/src/main/java/com/flashcart/order/service/OrderService.java` — trigger `OrderSsePublisher.publishAfterCommit(...)` on initial `PENDING` status insert.
4. `order-service/src/main/java/com/flashcart/order/saga/SagaOrchestrator.java` — trigger `OrderSsePublisher.publishAfterCommit(...)` whenever a Saga transition inserts into `order_status_history`.
5. `order-service/src/main/java/com/flashcart/order/api/controller/OrderController.java` — add `GET /orders/{id}/events` endpoint returning `ResponseEntity<SseEmitter>` (or `SseEmitter` with streaming headers).
6. `order-service/src/main/java/com/flashcart/order/metrics/OrderMetrics.java` — add SSE gauge and counters.
7. `order-service/src/main/resources/application.yml` — add `flashcart.order.sse.*` defaults.
8. `api-gateway/src/main/java/com/flashcart/gateway/config/GatewayRoutesConfig.java` — add `orders-events-sse` route with `response-timeout: -1`, `X-Accel-Buffering: no`, and no retries.
9. `api-gateway/src/main/resources/application.yml` — allow `Last-Event-ID` and `Cache-Control` in CORS `allowedHeaders`.

---

## 8. Verification Plan (Progressive Testing Policy)

1. **Focused unit tests:** `./mvnw -pl order-service test -Dtest=OrderSseRegistryUnitTest` (verifying limits, slow-client eviction, deduplication, and 1,000-emitter cleanup).
2. **Focused integration tests:**
   - `./mvnw -pl order-service test -Dtest=OrderSseIntegrationTest`
   - `./mvnw -pl api-gateway test -Dtest=GatewaySseStreamingIntegrationTest`
3. **Checkpoint verification:**
   - `./mvnw -pl api-gateway verify`
   - `./mvnw -pl order-service -am verify`
