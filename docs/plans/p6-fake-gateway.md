# Phase 6 — Simulated HTTP Payment Gateway (`p6-fake-gateway`)

> **Status:** Completed — profile-isolated durable simulated HTTP gateway verified (`./mvnw -pl payment-service -am verify`: 5/5 tests passed in 12.5s).  
> **Depends On:** [p6-payment-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p6-payment-design.md) (Approved).  
> **Scope:** Durable, HTTP-accessible simulated payment gateway strictly under `com.flashcart.payment.gateway.sim`, enabled **only** when the explicit Spring profile `sim-gateway` is active (`@Profile("sim-gateway")`). Supports charges, status lookups, refunds, configurable latency/faults, deterministic test controls, and separate tracking of actual financial operations vs. HTTP request attempts. **No real payment integration, no real financial data, and no `payment-service` ledger/saga orchestration yet.**

---

## 1. Why a Durable, Independently Transacted Simulated Gateway?

Testing payment resilience against a naive in-memory mock hides the hardest real-world failure modes:
1. **True Lost-Response (`CHARGE_BEFORE_TIMEOUT`) Semantics:** In production, a gateway can commit a customer's charge and then drop the HTTP response. Running the simulated gateway in an **independent `PROPAGATION_REQUIRES_NEW` PostgreSQL transaction** lets it durably commit a `CAPTURED` row in `sim_gateway_charge` *before* returning HTTP `504` or sleeping past the caller's read timeout—proving that subsequent status lookups and retries observe the real persisted charge even after a JVM restart.
2. **Strict Separation of Financial Operations vs. HTTP Attempts:** Under 20 concurrent duplicate charge requests, the gateway may handle `20` HTTP attempts (`http_attempts == 20`), but PostgreSQL's `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING` guarantees **exact `1` durable financial charge** (`sim_gateway_charge` row + `sim_gateway_financial_operations_total == 1`).
3. **Explicit Profile Isolation (`@Profile("sim-gateway")`):** Guarding all simulated gateway beans and HTTP endpoints with `@Profile("sim-gateway")` guarantees simulation routes (`/sim-gateway/**`) cannot accidentally be exposed when running without the explicit simulation profile.

---

## 2. Simulated Gateway Schema (`V1__init_sim_gateway_schema.sql`)

Stored in `payment_db` under a strictly isolated `sim_gateway_*` table prefix (never joined with `payment-service`'s own tables; accessed exclusively over HTTP):

1. **`sim_gateway_charge`:**
   - `idempotency_key VARCHAR(128) PRIMARY KEY`
   - `gateway_ref VARCHAR(128) NOT NULL UNIQUE` (`gw_chg_<uuid>`)
   - `order_id UUID NOT NULL`
   - `amount_cents BIGINT NOT NULL CHECK (amount_cents > 0)`
   - `currency VARCHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$')`
   - `status VARCHAR(24) NOT NULL CHECK (status IN ('CAPTURED', 'DECLINED'))`
   - `failure_reason VARCHAR(255) NULL`
   - `request_fingerprint VARCHAR(64) NOT NULL CHECK (char_length(request_fingerprint) = 64)`
   - `http_attempts INTEGER NOT NULL DEFAULT 1 CHECK (http_attempts >= 1)`
   - `created_at TIMESTAMPTZ NOT NULL`, `updated_at TIMESTAMPTZ NOT NULL`
2. **`sim_gateway_refund`:**
   - `idempotency_key VARCHAR(128) PRIMARY KEY`
   - `gateway_refund_ref VARCHAR(128) NOT NULL UNIQUE` (`gw_ref_<uuid>`)
   - `charge_gateway_ref VARCHAR(128) NOT NULL REFERENCES sim_gateway_charge (gateway_ref)`
   - `amount_cents BIGINT NOT NULL CHECK (amount_cents > 0)`
   - `currency VARCHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$')`
   - `status VARCHAR(24) NOT NULL CHECK (status IN ('COMPLETED', 'FAILED'))`
   - `failure_reason VARCHAR(255) NULL`
   - `request_fingerprint VARCHAR(64) NOT NULL CHECK (char_length(request_fingerprint) = 64)`
   - `http_attempts INTEGER NOT NULL DEFAULT 1 CHECK (http_attempts >= 1)`
   - `created_at TIMESTAMPTZ NOT NULL`, `updated_at TIMESTAMPTZ NOT NULL`

---

## 3. HTTP Endpoints & Fault Modes (`@Profile("sim-gateway")`)

| Method & Path | Headers | Behavior |
| :--- | :--- | :--- |
| `POST /sim-gateway/charges` | `Idempotency-Key` | Validates payload, applies configured latency/fault mode, atomically executes or replays charge (`201 Created` fresh / `200 OK` idempotent replay / `409 GATEWAY_IDEMPOTENCY_CONFLICT` on fingerprint mismatch / `503` on `SERVER_ERROR` / `504` after durable commit on `CHARGE_BEFORE_TIMEOUT`). |
| `GET /sim-gateway/charges/by-key/{idempotencyKey}` | *(none)* | Read-only durable status lookup (`200 OK` with `gatewayRef`, `status`, `amountCents`, `currency`, `httpAttempts`, or `404 GATEWAY_RECORD_NOT_FOUND`). |
| `POST /sim-gateway/refunds` | `Idempotency-Key` | Validates target `chargeGatewayRef` is `CAPTURED` and refund `amountCents <= charge.amountCents` + matching currency; atomically executes or replays refund (`201 Created` / `200 OK` replay / `409` conflict / `422` invalid refund target / `503` / `504` after durable commit on `CHARGE_BEFORE_TIMEOUT`). |
| `GET /sim-gateway/refunds/by-key/{idempotencyKey}` | *(none)* | Read-only durable refund status lookup (`200 OK` or `404`). |

### Configurable & Deterministic Fault Controls (`SimGatewayProperties` + `SimGatewayControl`)
- **Properties (`flashcart.payment.sim-gateway.*`):**
  - `min-latency-ms` (default `50`), `max-latency-ms` (default `800`) — random latency within `[min, max]` ms (configurable to `0..0` for fast deterministic tests).
  - `default-mode`: `SUCCESS` | `DECLINE` | `CHARGE_BEFORE_TIMEOUT` | `SERVER_ERROR` (default `SUCCESS`).
  - `timeout-response-delay-ms` (default `0` for immediate `504 Gateway Timeout`, or > client timeout to simulate real socket timeout).
- **Deterministic Per-Key Controls (`SimGatewayControl`):**
  - `programOutcomes(String idempotencyKey, SimOutcomeMode... modes)` — queues exact outcomes per HTTP attempt for a given key (e.g., attempt 1 = `CHARGE_BEFORE_TIMEOUT`, attempt 2 = `SUCCESS`).
  - `setDefaultMode(SimOutcomeMode)`, `setLatencyRangeMs(int minMs, int maxMs)`, `reset()`.
- **Separate Tracking:**
  - **HTTP request attempts:** `sim_gateway_http_requests_total{operation="charge|refund|lookup", outcome="..."}` + durable `http_attempts` column incremented on every HTTP attempt (including replays).
  - **Actual financial operations:** `sim_gateway_financial_operations_total{operation="charge|refund", status="captured|declined|completed|failed"}` incremented **strictly once** when a new durable row is committed in PostgreSQL (never on replay or `SERVER_ERROR` before commit).

---

## 4. File List

### Build & Configuration (2 Modified)
1. `payment-service/pom.xml` — add `spring-boot-starter-data-jpa`, `spring-boot-starter-jdbc`, `spring-boot-starter-validation`, `flyway-core`, `flyway-database-postgresql`, `postgresql`, plus test dependencies (`spring-boot-testcontainers`, `testcontainers/junit-jupiter`, `testcontainers/postgresql`).
2. `payment-service/src/main/resources/application.yml` — configure PostgreSQL datasource (`payment_db`), Flyway (`enabled: true`), JPA (`ddl-auto: validate`, `open-in-view: false`), `flashcart.payment.sim-gateway.*` defaults, and Actuator (`health,prometheus`).

### Database Migration (1 Added)
3. `payment-service/src/main/resources/db/migration/V1__init_sim_gateway_schema.sql` — creates `sim_gateway_charge` and `sim_gateway_refund` with all constraints.

### Simulated Gateway Package (`com.flashcart.payment.gateway.sim`, 11 Added)
4. `SimGatewayProperties.java` — `@ConfigurationProperties(prefix = "flashcart.payment.sim-gateway")`.
5. `SimOutcomeMode.java` — enum (`SUCCESS`, `DECLINE`, `CHARGE_BEFORE_TIMEOUT`, `SERVER_ERROR`).
6. `SimGatewayChargeEntity.java` & `SimGatewayRefundEntity.java` — JPA schema-validation entities (`ddl-auto: validate`).
7. `SimGatewayRepository.java` — `@Profile("sim-gateway")` JDBC repository using `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING`, `http_attempts` increment, and read-only lookups.
8. `SimGatewayControl.java` — `@Profile("sim-gateway")` deterministic per-key fault & latency controller for tests.
9. `SimGatewayMetrics.java` — `@Profile("sim-gateway")` Micrometer counters separating `sim_gateway_http_requests_total` from `sim_gateway_financial_operations_total`.
10. `SimGatewayException.java` & `SimGatewayExceptionHandler.java` — `@Profile("sim-gateway")` RFC 7807 `ProblemDetail` error handling (`400`, `404`, `409`, `422`, `503`, `504`).
11. `SimGatewayDtos.java` — Java `record` DTOs (`SimChargeRequest`, `SimChargeResponse`, `SimRefundRequest`, `SimRefundResponse`).
12. `SimGatewayService.java` — `@Profile("sim-gateway")` service executing every DB write inside an independent `TransactionTemplate` (`PROPAGATION_REQUIRES_NEW`), handling atomic idempotency, fingerprint verification, latency injection, and `CHARGE_BEFORE_TIMEOUT` durable commit before `504`.
13. `SimGatewayController.java` — `@Profile("sim-gateway")` REST controller exposing `/sim-gateway/charges`, `/sim-gateway/charges/by-key/{key}`, `/sim-gateway/refunds`, and `/sim-gateway/refunds/by-key/{key}`.

### Tests & Documentation (3)
14. `payment-service/src/test/java/com/flashcart/payment/PaymentServiceApplicationTests.java` — updated with `@Testcontainers` PostgreSQL verifying default profile boots **without** `SimGatewayController` active.
15. `payment-service/src/test/java/com/flashcart/payment/gateway/sim/SimGatewayIntegrationTest.java` — `@ActiveProfiles("sim-gateway")` PostgreSQL `16.16-alpine` Testcontainers suite verifying:
    - Profile isolation (verified in `PaymentServiceApplicationTests` without profile vs. active here).
    - **20 concurrent duplicate charge requests** (Java 21 virtual threads + start gate) -> **exact `1` `201 Created` + `19` `200 OK`**, `1` durable row in `sim_gateway_charge`, `http_attempts == 20`, `sim_gateway_financial_operations_total == 1`, `sim_gateway_http_requests_total == 20`.
    - Payload conflict (`409 GATEWAY_IDEMPOTENCY_CONFLICT`) with zero extra financial operations.
    - `DECLINE` and `SERVER_ERROR` (`503`, zero row created so retry succeeds).
    - **Lost response (`CHARGE_BEFORE_TIMEOUT`):** returns `504 Gateway Timeout`, yet `GET /sim-gateway/charges/by-key/{key}` immediately finds the durable `CAPTURED` record, and retrying `POST /sim-gateway/charges` with the same key replays `200 OK` with the exact same `gatewayRef` (zero double-charge).
    - **Refund idempotency & lost-response refund:** concurrent duplicate refunds execute exactly once; refund payload conflict returns `409`; refund `CHARGE_BEFORE_TIMEOUT` commits `COMPLETED` durably and is discoverable via `GET /sim-gateway/refunds/by-key/{key}`.
    - **Restart recovery:** simulates restart by clearing all in-memory state (`SimGatewayControl.reset()`) and verifying persisted charges/refunds survive in PostgreSQL, replay idempotently, and reject payload conflicts after restart.
    - Configurable random latency range (`50..120ms` verified).
16. `docs/metrics.md` & `docs/plans/p6-fake-gateway.md` — document simulated gateway metrics and mark `Completed`.

---

## 5. Verification Plan (Progressive Testing Policy)
1. **During implementation:** Compile `payment-service` and run focused `SimGatewayIntegrationTest`.
2. **At checkpoint completion:** Run affected-module verification (`./mvnw -pl payment-service -am verify`).
3. **Unrelated modules** will not be rerun (`pom.xml`, `common`, and `outbox-starter` remain unchanged).
