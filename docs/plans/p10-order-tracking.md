# Phase 10 — Customer Order Tracking & Admin Saga Timeline (`p10-order-tracking`)

> **Status:** Completed — customer order tracking (`GET /orders/{id}/status` with ownership-first ETag/304 & private cache revalidation), dual-protected admin Saga timeline (`GET /orders/{id}/timeline`), and unit/integration/gateway tests verified.  
> **Depends On:** Completed Phases 5, 7, 8, and 9 (`order-service`, `api-gateway`).  
> **Goal:** Implement customer-facing order tracking (`GET /orders/{id}/status`) with ETag/conditional `304 Not Modified` revalidation and strict ownership enforcement, plus a dual-protected administrative Saga timeline (`GET /orders/{id}/timeline`) blocked at `api-gateway` and fail-closed authenticated in `order-service`.

---

## 1. Public Status Mapping & Unresolved Compensation Rule

Every internal `OrderStatus` maps deterministically to one of four customer-facing statuses (`PublicOrderStatus`):

| Internal `OrderStatus` | Public Status | Customer-Friendly Message | Terminal? |
| :--- | :--- | :--- | :---: |
| `PENDING` | `Placed` | `"Your order has been placed and is awaiting processing."` | No |
| `INVENTORY_RESERVED` | `Processing` | `"Your order is being processed."` | No |
| `PAYMENT_PENDING` | `Processing` | `"Your order is being processed."` | No |
| `PAID` | `Processing` | `"Your order is being processed."` | No |
| `CONFIRMED` | `Confirmed` | `"Your order has been confirmed."` | Yes |
| `CANCELLED` | `Cancelled` | `"Your order was cancelled."` | Yes |
| `FAILED` | `Cancelled` | `"Your order could not be completed and was cancelled."` | Yes |

- **Unresolved Compensation Guarantee:** If `saga_state.status` is `COMPENSATING_INVENTORY`, `COMPENSATING_PAYMENT`, or `MANUAL_INTERVENTION`, the public status is **always** `Processing` (non-terminal), never prematurely exposing `Confirmed` or `Cancelled` while compensation is still in flight or escalated.
- **Chronological Customer History (No Internal Leakage):**
  - Reads `order_status_history` ordered strictly chronologically (`ORDER BY created_at ASC, id ASC`).
  - Maps each `toStatus` to `PublicOrderStatus`, collapses consecutive identical public statuses (preserving the earliest timestamp at which the customer milestone was reached—e.g. `INVENTORY_RESERVED -> PAYMENT_PENDING -> PAID` collapses into one `Processing` milestone), and **never** includes `reason`, internal enum names, Saga steps, or error messages.

---

## 2. Authorization, Strong ETag & Private Cache Revalidation (`GET /orders/{id}/status`)

1. **Authorization Checked First (Zero Oracle Leakage):**
   - Validates `X-User-Id` header (`400` if missing/malformed) and loads the order scoped by `(orderId, userId)`.
   - If the order does not exist **or** belongs to a different user -> immediately returns **`404 Not Found`** (`ORDER_NOT_FOUND`) **before** evaluating `If-None-Match` or generating an `ETag`.
2. **Strong Representation-Derived ETag:**
   - Serializes the complete `OrderStatusResponse` (`orderId`, `status`, `message`, `updatedAt`, `history`) to canonical JSON and hashes it with SHA-256 -> strong quoted ETag `"<sha256-hex>"`.
   - Any mutation to status, message, timestamp, or history automatically produces a new ETag.
3. **Conditional `304 Not Modified` & Cache Headers:**
   - Parses `If-None-Match` (supporting multiple comma-separated ETags, `*`, and weak `W/` prefix comparison per RFC 9110 §13.1.2).
   - Always emits `Cache-Control: private, no-cache`, `Vary: X-User-Id`, and `ETag: "<hash>"` so private user responses are never cached in shared proxies and browsers revalidate on every check.
   - On match -> returns **`304 Not Modified`** with `ETag`, `Cache-Control: private, no-cache`, `Vary: X-User-Id`, and an empty body.

---

## 3. Dual-Protected Admin Saga Timeline (`GET /orders/{id}/timeline`)

1. **Gateway Protection (`api-gateway` — `EdgeAccessControlFilter`):**
   - Explicitly blocks `/orders/{id}/timeline` and `/api/orders/{id}/timeline` (any path matching `/orders/.../timeline`) with **`403 Forbidden`** RFC 7807 `ProblemDetail` (`ENDPOINT_FORBIDDEN`, metric `gateway_blocked_requests_total{category="admin"}`).
   - `X-Admin-Token` is already stripped on all public routes at the gateway edge.
2. **Service-Level Fail-Closed Auth (`order-service`):**
   - Reuses `ORDER_ADMIN_TOKEN` (`flashcart.order.admin.token`, constant-time `MessageDigest.isEqual`):
     - Unconfigured/blank -> **`503 Service Unavailable`** (`ADMIN_AUTH_UNCONFIGURED`).
     - Missing/invalid `X-Admin-Token` -> **`401 Unauthorized`** (`UNAUTHORIZED`).
3. **Admin Timeline Payload (`OrderTimelineResponse`):**
   - Full order summary (`orderId`, `userId`, `internalStatus`, `publicStatus`, `totalCents`, `currency`, `version`, `createdAt`, `updatedAt`).
   - Durable `saga_state` (`sagaStatus`, `currentStep`, `expectedReplyType`, `retryCount`, `stepDeadlineAt`, `inventoryExpired`, `correlationId`, `lastError`, `version`, `updatedAt`).
   - Chronological `statusHistory` (`ORDER BY created_at ASC, id ASC`, including `fromStatus`, `toStatus`, `reason`, `createdAt`).
   - Chronological `processedReplies` from `saga_inbox` (`messageId`, `messageType`, `processedAt`).
   - Chronological `outboxEvents` from `outbox_event` (`eventId`, `eventType`, `createdAt`, `publishedAt`).

---

## 4. File List

### New Files (5)
1. `order-service/src/main/java/com/flashcart/order/tracking/PublicOrderStatus.java` — `Placed`, `Processing`, `Confirmed`, `Cancelled` enum + exhaustive mapping from `OrderStatus` & `SagaStatus`.
2. `order-service/src/main/java/com/flashcart/order/tracking/OrderTrackingDtos.java` — Java `record`s for `OrderStatusResponse`, `CustomerStatusEvent`, `OrderTimelineResponse`, `SagaStateView`, `TimelineStatusHistoryEntry`, `TimelineInboxEntry`, `TimelineOutboxEntry`.
3. `order-service/src/main/java/com/flashcart/order/tracking/OrderTrackingService.java` — ownership-scoped status view, canonical SHA-256 ETag computation, `If-None-Match` matching, and admin Saga timeline aggregation.
4. `order-service/src/test/java/com/flashcart/order/tracking/PublicOrderStatusTest.java` — exhaustive parameterized mapping test covering every `OrderStatus` and every `SagaStatus` (including unresolved compensation non-terminal check).
5. `order-service/src/test/java/com/flashcart/order/OrderTrackingIntegrationTest.java` — PostgreSQL Testcontainer: ownership (`404` for wrong user even with matching `If-None-Match`), `200` + `ETag` + `Cache-Control: private, no-cache`, `304 Not Modified`, ETag change on state transition, chronological history ordering without internal reasons, unresolved compensation staying `Processing`, admin timeline auth (`401` invalid token, `200` valid token with full Saga/history/inbox/outbox timeline).

### Modified Files (5)
6. `order-service/src/main/java/com/flashcart/order/api/controller/OrderController.java` — add `GET /orders/{id}/status` and `GET /orders/{id}/timeline` (with fail-closed `X-Admin-Token` validation).
7. `order-service/src/main/java/com/flashcart/order/metrics/OrderMetrics.java` — record `order_operations_total` for `status` (`200`/`304`/`not_found`) and `timeline`.
8. `api-gateway/src/main/java/com/flashcart/gateway/filter/EdgeAccessControlFilter.java` — block `/orders/*/timeline` and `/api/orders/*/timeline` with `403` `ProblemDetail`.
9. `api-gateway/src/test/java/com/flashcart/gateway/ApiGatewayIntegrationTest.java` — add `/api/orders/123/timeline` and `/orders/123/timeline` to blocked endpoint assertions and verify `/api/orders/123/status` routes cleanly.
10. `docs/plans/p10-order-tracking.md` — mark `Completed` upon verification.

---

## 5. Verification Plan (Progressive Testing Policy)
1. Focused tests in `order-service`: `./mvnw -pl order-service -am test -Dtest=PublicOrderStatusTest,OrderTrackingIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`
2. Focused tests in `api-gateway`: `./mvnw -pl api-gateway -am test -Dtest=ApiGatewayIntegrationTest`
3. Checkpoint verification of affected modules: `./mvnw -pl api-gateway,order-service -am verify`
