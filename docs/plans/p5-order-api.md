# Phase 5 — Order Schema, Aggregate & REST API (`p5-order-api`)

> **Status:** Completed — Flyway schema, domain state machine, catalog validation, user-scoped idempotency, atomic outbox persistence, and REST API verified (`./mvnw -pl order-service -am verify`: 58/58 tests passed in 16.2s).  
> **Depends On:** [p5-order-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p5-order-design.md) (Approved).  
> **Scope:** Flyway schema (`order_db`), domain-owned `Order` aggregate and `OrderStatus` state machine, direct `catalog-service` HTTP validation (prices, currency, availability, and drift detection), user-scoped idempotency with replay before external validation, atomic persistence (`orders`, `order_item`, `order_status_history`, `order_idempotency`, `outbox_event`), and REST endpoints `POST /orders`, `GET /orders/{id}`, `GET /orders?page=&size=`.  
> **Explicitly Out of Scope:** No `inventory-service` calls, no `payment-service` calls, and no public state-transition endpoints (e.g., no `POST /orders/{id}/cancel` yet).

---

## 1. Why This Implementation Structure?

1. **Domain-Enforced State Integrity:** Placing the legal transition graph inside `OrderStatus` and `Order.transitionTo(...)` ensures no service or future saga step can bypass transition rules or mutate terminal states (`CONFIRMED`, `CANCELLED`, `FAILED`).
2. **Stale-Price & Availability Protection:** Validating every product directly against `catalog-service` (outside DB transactions) rejects unknown/inactive products with typed `422` errors, detects client/cart price or currency drift with `409 Conflict`, and computes every line total and order total server-side using overflow-safe `long` arithmetic (`Math.multiplyExact` / `Math.addExact`).
3. **Replay Before External Validation + Atomic Race Serialization:** Checking `order_idempotency` before calling `catalog-service` lets idempotent retries succeed (`200 OK`) even if catalog prices later changed or `catalog-service` is momentarily slow; for concurrent first-time arrivals, `INSERT INTO order_idempotency ... ON CONFLICT (user_id, idempotency_key) DO NOTHING` inside the single PostgreSQL ACID write transaction guarantees **exact 1 order** across 20 concurrent identical `POST /orders` requests.

---

## 2. Endpoints & Error Contract

| Endpoint | Required Headers | Success | Key Error Codes |
| :--- | :--- | :--- | :--- |
| `POST /orders` | `X-User-Id`, `Idempotency-Key` | `201 Created` (fresh) / `200 OK` (idempotent replay) | `400` (`MISSING_USER_ID`, `MISSING_IDEMPOTENCY_KEY`, `INVALID_PARAMETER`, `DUPLICATE_PRODUCT`), `409` (`IDEMPOTENCY_CONFLICT`, `PRICE_MISMATCH`, `CURRENCY_MISMATCH`), `422` (`PRODUCT_NOT_FOUND`, `PRODUCT_INACTIVE`, `MIXED_CURRENCY_ORDER`, `MONETARY_OVERFLOW`), `503` (`CATALOG_UNAVAILABLE`) |
| `GET /orders/{id}` | `X-User-Id` | `200 OK` (order + immutable items + status history) | `400` (`MISSING_USER_ID`, `INVALID_PARAMETER`), `404` (`ORDER_NOT_FOUND` — also returned when owned by another user) |
| `GET /orders?page=&size=` | `X-User-Id` | `200 OK` (`PagedResponse<OrderSummaryResponse>`, default `page=0, size=20`, max `size=100`) | `400` (`MISSING_USER_ID`, `INVALID_PARAMETER`) |

### `POST /orders` Request & Drift Detection
- `CreateOrderRequest(String expectedCurrency, List<CreateOrderItemRequest> items)`
- `CreateOrderItemRequest(UUID productId, Integer quantity, Long expectedUnitPriceCents)`
- `expectedCurrency` and `expectedUnitPriceCents` are optional client/cart hints:
  - If `expectedUnitPriceCents != null` and differs from `catalog-service`'s authoritative `priceCents` -> **`409 Conflict` (`PRICE_MISMATCH`)** with `productId`, `expectedUnitPriceCents`, and `currentUnitPriceCents`.
  - If `expectedCurrency != null` and differs from `catalog-service`'s authoritative `currency` -> **`409 Conflict` (`CURRENCY_MISMATCH`)** with `expectedCurrency` and `currentCurrency`.
  - Regardless of hints, `order-service` **always** uses `catalog-service`'s authoritative `sku`, `name`, `priceCents`, and `currency` to compute totals and persist immutable snapshots.

---

## 3. File List

### Build & Configuration (2)
1. `order-service/pom.xml` — add `spring-boot-starter-data-jpa`, `spring-boot-starter-jdbc`, `spring-boot-starter-validation`, `flyway-core`, `flyway-database-postgresql`, `postgresql`, plus test dependencies (`spring-boot-testcontainers`, `testcontainers/junit-jupiter`, `testcontainers/postgresql`, `wiremock-standalone:3.13.0`).
2. `order-service/src/main/resources/application.yml` — configure PostgreSQL datasource (`order_db`, `ORDER_DB_URL`/`USER`/`PASSWORD`), Flyway (`enabled: true`), JPA (`ddl-auto: validate`, `open-in-view: false`), `flashcart.order.catalog.*` (base URL + connect/read timeouts), and Actuator (`health,prometheus`).

### Database Migration (1)
3. `order-service/src/main/resources/db/migration/V1__init_order_schema.sql` — creates `orders`, `order_item`, `order_status_history`, `order_idempotency`, and `outbox_event` with all `CHECK`, `UNIQUE`, `PRIMARY KEY`, and partial/composite indexes from [p5-order-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p5-order-design.md).

### Domain & Persistence Entities (8)
4. `order-service/src/main/java/com/flashcart/order/domain/OrderStatus.java` — 7-state enum owning `canTransitionTo(OrderStatus)`, `assertCanTransitionTo(OrderStatus)`, and `isTerminal()`.
5. `order-service/src/main/java/com/flashcart/order/domain/Order.java` — domain aggregate enforcing legal transitions (`transitionTo(OrderStatus, String reason, String changedBy, Instant now)`), version increment, and history creation.
6. `order-service/src/main/java/com/flashcart/order/domain/OrderEntity.java` — JPA schema-validation mapping for `orders`.
7. `order-service/src/main/java/com/flashcart/order/domain/OrderItemEntity.java` — JPA schema-validation mapping for `order_item`.
8. `order-service/src/main/java/com/flashcart/order/domain/OrderStatusHistoryEntity.java` — JPA schema-validation mapping for `order_status_history`.
9. `order-service/src/main/java/com/flashcart/order/domain/OrderIdempotencyEntity.java` — JPA schema-validation mapping for `order_idempotency` (composite PK).
10. `order-service/src/main/java/com/flashcart/order/domain/OutboxEventEntity.java` — JPA schema-validation mapping for `outbox_event`.
11. `order-service/src/main/java/com/flashcart/order/repository/OrderJdbcRepository.java` — explicit SQL/JDBC persistence for atomic order/item/history/idempotency/outbox writes, user-scoped ownership queries, and paginated user order listings.

### Catalog Client, Config, Service, Metrics & API (13)
12. `order-service/src/main/java/com/flashcart/order/config/OrderProperties.java` — `@ConfigurationProperties(prefix = "flashcart.order")` (catalog base URL, connect/read timeouts, idempotency TTL hours).
13. `order-service/src/main/java/com/flashcart/order/config/OrderClockConfig.java` — `@Bean @ConditionalOnMissingBean Clock`.
14. `order-service/src/main/java/com/flashcart/order/client/CatalogProductDto.java` — Java `record` matching `catalog-service`'s `GET /products/{id}` response.
15. `order-service/src/main/java/com/flashcart/order/client/CatalogClient.java` — `RestClient`-based client with bounded timeouts mapping `404` -> `PRODUCT_NOT_FOUND` (`422`) and `5xx`/I/O errors -> `CATALOG_UNAVAILABLE` (`503`).
16. `order-service/src/main/java/com/flashcart/order/metrics/OrderMetrics.java` — `order.operations` (`order_operations_total`) and `order.operation.duration` (`order_operation_duration_seconds`).
17. `order-service/src/main/java/com/flashcart/order/api/error/OrderException.java` — typed domain/API exception with HTTP status, `errorCode`, and optional structured properties (`productId`, `expectedUnitPriceCents`, `currentUnitPriceCents`, `expectedCurrency`, `currentCurrency`).
18. `order-service/src/main/java/com/flashcart/order/api/error/OrderExceptionHandler.java` — RFC 7807 `ProblemDetail` exception handler.
19. `order-service/src/main/java/com/flashcart/order/api/dto/CreateOrderItemRequest.java`
20. `order-service/src/main/java/com/flashcart/order/api/dto/CreateOrderRequest.java`
21. `order-service/src/main/java/com/flashcart/order/api/dto/OrderItemResponse.java`
22. `order-service/src/main/java/com/flashcart/order/api/dto/OrderStatusHistoryResponse.java`
23. `order-service/src/main/java/com/flashcart/order/api/dto/OrderResponse.java` & `OrderSummaryResponse.java` & `PagedResponse.java`
24. `order-service/src/main/java/com/flashcart/order/service/OrderService.java` — orchestration of input validation, fast-path idempotency replay before catalog calls, catalog price/currency/availability validation, overflow-safe totals, and atomic PostgreSQL persistence (`TransactionTemplate`) of order, items, initial history, idempotency link, and `OrderCreated` outbox event.
25. `order-service/src/main/java/com/flashcart/order/api/controller/OrderController.java` — exposes strictly `POST /orders`, `GET /orders/{id}`, and `GET /orders?page=&size=`.

### Tests & Documentation (4)
26. `order-service/src/test/java/com/flashcart/order/domain/OrderStateMachineTest.java` — `@ParameterizedTest` covering **every** legal transition (`12` edges), **every** illegal transition (including all outbound edges from terminal states `CONFIRMED`, `CANCELLED`, `FAILED`), version increment, and history recording.
27. `order-service/src/test/java/com/flashcart/order/service/OrderServiceUnitTest.java` — SHA-256 order-independent fingerprinting, overflow-safe arithmetic (`Math.multiplyExact` / `Math.addExact`), single-currency enforcement, and validation errors.
28. `order-service/src/test/java/com/flashcart/order/OrderApiIntegrationTest.java` — PostgreSQL `16.16-alpine` Testcontainers + WireMock (`catalog-service`) covering:
    - Order creation with authoritative catalog snapshots, server-side integer totals, initial `PENDING` history, and `OrderCreated` outbox event.
    - Price drift (`409 PRICE_MISMATCH`), currency drift (`409 CURRENCY_MISMATCH`), mixed-currency basket (`422 MIXED_CURRENCY_ORDER`), unknown product (`422 PRODUCT_NOT_FOUND`), inactive product (`422 PRODUCT_INACTIVE`), and catalog outage (`503 CATALOG_UNAVAILABLE`).
    - Idempotent replay (`200 OK`) **verified to make zero calls to WireMock** even after catalog price changes; payload mismatch (`409 IDEMPOTENCY_CONFLICT`); cross-user key isolation.
    - Ownership enforcement (`GET /orders/{id}` returns `404` for another user; `GET /orders?page=&size=` returns only caller's orders paginated).
    - **20 concurrent identical `POST /orders` requests** (Java 21 virtual threads + `CountDownLatch` start gate) -> **exact `1` `201 Created` + `19` `200 OK`**, exact `1` row in `orders`, exact `1` row in `outbox_event`.
    - **Transaction rollback test** (PostgreSQL trigger fault on `outbox_event`) -> verifies `orders`, `order_item`, `order_status_history`, `order_idempotency`, and `outbox_event` all roll back atomically (0 rows left).
    - `/actuator/health` and `/actuator/prometheus` metric verification.
29. `docs/metrics.md` — add Section 5 (`order-service` metrics).

---

## 4. Verification Plan (Progressive Testing Policy)
1. **During implementation:** Compile `order-service` and run focused unit/state-machine tests (`OrderStateMachineTest`, `OrderServiceUnitTest`), then `OrderApiIntegrationTest`.
2. **At checkpoint completion:** Run affected-module verification (`./mvnw -pl order-service -am verify`).
3. **Unrelated modules** will not be rerun (`common` and parent `pom.xml` remain unchanged).
