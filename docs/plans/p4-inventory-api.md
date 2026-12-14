# Phase 4 — Inventory Schema, Conditional UPDATE Strategy & REST API (`p4-inventory-api`)

> **Status:** Completed — focused tests and affected-module verification (`./mvnw -pl inventory-service -am verify`) pass.  
> **Depends On:** [p4-inventory-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p4-inventory-design.md) (Approved — Strategy A: Conditional `UPDATE` in `sku ASC` order).  
> **Scope:** Flyway schema (`inventory_db`), PostgreSQL constraints, conditional `UPDATE` reservation engine (`reserve`, `confirm`, `release`), stock provisioning/read endpoints, Micrometer metrics, and unit + PostgreSQL Testcontainers integration tests. (Scheduled 15-minute expiry sweeper & hot-SKU concurrency benchmarking follow in subsequent Phase 4 prompts, while `confirm` already strictly rejects expired reservations.)

---

## Why This Implementation Structure

Using PostgreSQL `INSERT ... ON CONFLICT DO NOTHING` for `reservation_order` combined with conditional `UPDATE stock_item ... WHERE sku = :sku AND on_hand - reserved >= :qty` in lexicographic `sku ASC` order achieves four guarantees inside a **single ACID transaction** with zero application retry loops:

1. **Concurrent Idempotency Without Aborted Transactions:** In PostgreSQL `READ COMMITTED`, `INSERT INTO reservation_order ... ON CONFLICT DO NOTHING` blocks a concurrent duplicate until the first transaction commits or rolls back—then lets the duplicate immediately read the winner's committed reservation (or return `409 IDEMPOTENCY_CONFLICT` on fingerprint mismatch).
2. **All-or-Nothing Multi-Item Atomicity:** If any SKU in an order fails its conditional `UPDATE` (`rowsAffected == 0`), throwing `InventoryException` (`OUT_OF_STOCK` with the failing `sku`, or `SKU_NOT_FOUND`) rolls back every prior SKU update and the `reservation_order` claim cleanly.
3. **Deadlock-Free Lock Hierarchy:** Every multi-SKU operation sorts target SKUs `sku ASC`; `confirm` and `release` lock `reservation` rows (`ORDER BY sku ASC, id ASC FOR UPDATE`) before updating `stock_item` in `sku ASC` order.
4. **Strict Expiry Enforcement:** `confirm(orderId)` rejects any `HELD` reservation where `now >= expires_at` with `409 RESERVATION_EXPIRED`, preventing late confirmations even before a background sweeper runs.

---

## 1. Flyway Schema (`V1__init_inventory_schema.sql`)

Three tables in `inventory_db` (`spring.jpa.hibernate.ddl-auto=validate`):

1. **`stock_item`**:
   - `sku VARCHAR(64) PRIMARY KEY`
   - `on_hand INTEGER NOT NULL CHECK (on_hand >= 0)`
   - `reserved INTEGER NOT NULL CHECK (reserved >= 0)`
   - `version BIGINT NOT NULL DEFAULT 0`
   - `updated_at TIMESTAMPTZ NOT NULL`
   - `CONSTRAINT chk_stock_item_reserved_lte_on_hand CHECK (reserved <= on_hand)`
2. **`reservation_order`**:
   - `order_id UUID PRIMARY KEY`
   - `idempotency_key VARCHAR(128) NOT NULL UNIQUE`
   - `request_fingerprint VARCHAR(64) NOT NULL`
   - `created_at TIMESTAMPTZ NOT NULL`
3. **`reservation`**:
   - `id UUID PRIMARY KEY`
   - `order_id UUID NOT NULL`
   - `sku VARCHAR(64) NOT NULL REFERENCES stock_item(sku)`
   - `quantity INTEGER NOT NULL CHECK (quantity > 0)`
   - `status VARCHAR(16) NOT NULL CHECK (status IN ('HELD', 'CONFIRMED', 'RELEASED', 'EXPIRED'))`
   - `expires_at TIMESTAMPTZ NOT NULL`
   - `created_at TIMESTAMPTZ NOT NULL`
   - `updated_at TIMESTAMPTZ NOT NULL`
   - `CONSTRAINT uq_reservation_order_sku UNIQUE (order_id, sku)`
   - Indexes: `idx_reservation_order_id (order_id)` and partial index `idx_reservation_held_expires_at (expires_at, id) WHERE status = 'HELD'`.

---

## 2. REST API Contract

| Endpoint | Headers | Request Body | Success | Typed Error Codes (RFC 7807 `ProblemDetail`) |
| :--- | :--- | :--- | :--- | :--- |
| `POST /inventory/reservations` | **`Idempotency-Key`** (required) | `{ "orderId": "<uuid>", "items": [{ "sku": "...", "quantity": 1 }] }` | `201 Created` (fresh) / `200 OK` (idempotent replay) (`ReservationOrderResponse`) | `400 INVALID_PARAMETER` / `MISSING_IDEMPOTENCY_KEY`, `404 SKU_NOT_FOUND` (with `sku`), `409 OUT_OF_STOCK` (with `sku`), `409 IDEMPOTENCY_CONFLICT` |
| `POST /inventory/reservations/{orderId}/confirm` | `Idempotency-Key` (optional; naturally idempotent by `orderId`) | *(none)* | `200 OK` (`ReservationOrderResponse`) | `404 RESERVATION_NOT_FOUND`, `409 RESERVATION_EXPIRED`, `409 RESERVATION_ALREADY_RELEASED` |
| `DELETE /inventory/reservations/{orderId}` | `Idempotency-Key` (optional; naturally idempotent by `orderId`) | *(none)* | `200 OK` (`ReservationOrderResponse`) | `404 RESERVATION_NOT_FOUND`, `409 RESERVATION_ALREADY_CONFIRMED` |
| `GET /inventory/{sku}` | *(none)* | *(none)* | `200 OK` (`StockItemResponse`: `sku`, `onHand`, `reserved`, `available`, `version`, `updatedAt`) | `404 SKU_NOT_FOUND` |
| `PUT /inventory/{sku}` | *(none; naturally idempotent absolute set)* | `{ "onHand": 100 }` | `200 OK` (`StockItemResponse`) | `400 INVALID_PARAMETER`, `409 INVALID_STOCK_LEVEL` (`onHand < reserved`) |

> **Typed `OUT_OF_STOCK` ProblemDetail:** Includes `"errorCode": "OUT_OF_STOCK"` and `"sku": "<failingSku>"` so `order-service` and storefront clients know the exact SKU that ran out of stock.

---

## 3. File List

### Modified Files (2)
1. `inventory-service/pom.xml` — add `spring-boot-starter-data-jpa`, `spring-boot-starter-jdbc`, `spring-boot-starter-validation`, `flyway-core`, `flyway-database-postgresql`, `postgresql` (`runtime`), and Testcontainers (`spring-boot-testcontainers`, `testcontainers:junit-jupiter`, `testcontainers:postgresql`).
2. `inventory-service/src/main/resources/application.yml` — configure PostgreSQL (`127.0.0.1:${POSTGRES_PORT:5436}/inventory_db`), Flyway (`enabled: true`), JPA (`ddl-auto: validate`, `open-in-view: false`), `flashcart.inventory.reservation-ttl-minutes: 15`, and Actuator (`health,prometheus`, `show-details: always`).

### New Database Migration (1)
3. `inventory-service/src/main/resources/db/migration/V1__init_inventory_schema.sql` — `stock_item`, `reservation_order`, `reservation`, constraints, and partial index.

### New Main Source Files (`inventory-service/src/main/java/com/flashcart/inventory/...`)
4. `config/InventoryProperties.java` — `@ConfigurationProperties(prefix = "flashcart.inventory")` (`reservationTtlMinutes = 15`).
5. `domain/ReservationStatus.java` — enum (`HELD`, `CONFIRMED`, `RELEASED`, `EXPIRED`).
6. `domain/StockItemEntity.java` — JPA entity mapped to `stock_item` (validated by Hibernate `ddl-auto=validate`).
7. `domain/ReservationEntity.java` — JPA entity mapped to `reservation`.
8. `repository/InventoryJdbcRepository.java` — conditional `UPDATE`s for `reserve`, `confirm`, `release`, `upsertStock`, `claimReservationOrder` (`INSERT ... ON CONFLICT DO NOTHING`), `lockOrderReservationsForUpdate` (`ORDER BY sku ASC, id ASC FOR UPDATE`), and stock/reservation queries.
9. `api/dto/ReserveItemRequest.java`, `ReserveRequest.java`, `UpsertStockRequest.java`, `StockItemResponse.java`, `ReservationItemResponse.java`, `ReservationOrderResponse.java` — Java `record` DTOs.
10. `api/error/InventoryException.java`, `InventoryExceptionHandler.java` — RFC 7807 `ProblemDetail` handler including typed `errorCode` and optional `sku` property.
11. `service/InventoryService.java` — `reserve(orderId, items, idempotencyKey)`, `confirm(orderId)`, `release(orderId)`, `getStock(sku)`, `upsertStock(sku, onHand)` with SHA-256 request fingerprinting, deterministic `sku ASC` ordering, strict expiry checks, and Micrometer metrics.
12. `api/controller/InventoryController.java` — `POST /inventory/reservations`, `POST /inventory/reservations/{orderId}/confirm`, `DELETE /inventory/reservations/{orderId}`, `GET /inventory/{sku}`, `PUT /inventory/{sku}` (constructor injection only).
13. `metrics/InventoryMetrics.java` — low-cardinality `inventory.reservations{action, outcome}` counter and `inventory.reservation.duration{action}` timer exposed at `/actuator/prometheus`.

### New Test Files (`inventory-service/src/test/java/com/flashcart/inventory/...`)
14. `service/InventoryServiceTest.java` — unit tests for validation (empty items, duplicate SKUs, non-positive quantity, blank `Idempotency-Key`), SHA-256 fingerprint determinism regardless of input item order, and invalid state transition guards.
15. `InventoryApiIntegrationTest.java` — real `postgres:16.16-alpine` Testcontainer covering:
    - Flyway migration + database constraint checks (`reserved <= on_hand`, `on_hand >= 0`, `quantity > 0`, `UNIQUE (order_id, sku)`)
    - Full lifecycle & exact stock accounting: `PUT` provision -> `POST` reserve (`HELD`) -> `POST confirm` (`CONFIRMED`: `on_hand` & `reserved` decremented) and `DELETE` release (`RELEASED`: `reserved` decremented, `on_hand` unchanged)
    - Multi-item rollback: `[SKU-A: 2, SKU-B: 5]` where `SKU-B` has only `2` -> `409 OUT_OF_STOCK` with `"sku": "SKU-B"`, and `SKU-A`'s `reserved` remains `0`
    - Idempotent retries (sequential & concurrent identical `POST /inventory/reservations` -> single hold; payload mismatch -> `409 IDEMPOTENCY_CONFLICT`; repeated `confirm` & `release` -> idempotent `200 OK`)
    - Invalid transitions (`CONFIRMED -> RELEASED` -> `409`, `RELEASED -> CONFIRMED` -> `409`, confirming an expired `HELD` reservation -> `409 RESERVATION_EXPIRED`)
    - Multi-SKU deadlock resistance (concurrent `[SKU-A, SKU-B]` vs `[SKU-B, SKU-A]` -> zero deadlocks)
    - `/actuator/health` (`db: UP`) and `/actuator/prometheus` (`inventory_reservations_total`, `inventory_reservation_duration_seconds`)

---

## 4. Verification Plan (Progressive Testing Policy)

1. **During implementation:** Compile `inventory-service` and run focused unit + PostgreSQL Testcontainers tests (`./mvnw -pl inventory-service -am test -Dtest=InventoryServiceTest,InventoryApiIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`).
2. **At checkpoint completion:** Run affected-module verification (`./mvnw -pl inventory-service -am verify`).
3. **Unrelated modules** will not be rerun (`common` and parent `pom.xml` remain unchanged).
