# Phase 1 — Catalog Service REST API (`p1-rest-api`)

## Why This Architecture

With `V1__init.sql` locking in our database invariants, the next step is exposing a clean, resilient HTTP API for `catalog-service`:
- **Strict Layering (`controller -> service -> repository`):** Controllers handle HTTP semantics, validation, and headers; services own transaction boundaries and business rules; repositories own persistence. JPA entities are never returned from controllers—every request/response is an immutable Java `record`.
- **No Lazy-Loading Leaks or N+1 Queries:** Setting `spring.jpa.open-in-view=false` and storing `UUID categoryId` directly on `ProductEntity` (no `@ManyToOne`/`@OneToMany` entity graphs) eliminates N+1 queries and `LazyInitializationException` by construction.
- **Durable Idempotency (`V2__idempotency_key.sql`):** Per `AGENTS.md`, every retryable write endpoint enforces an `Idempotency-Key` header. Atomic PostgreSQL key claiming + response storage inside the same transaction makes retries safe across restarts and concurrent duplicate requests with zero stuck keys.
- **Optimistic Locking (`@Version`):** Requiring `version` on `PUT /products/{id}` prevents silent lost updates when two clients edit the same product concurrently.
- **Outbox Recording Deferred:** Transactional outbox recording and Kafka publishing are **explicitly deferred to Prompt 1.3**. `outbox_event` and the `ProductChanged` contract remain preserved; we never bypass the outbox with direct Kafka writes. *(Temporary limitation: until Prompt 1.3 is implemented, `search-service` will not yet synchronize with catalog writes.)*

---

## 1. Dependencies & Configuration

### `catalog-service/pom.xml` Additions (BOM-managed by Spring Boot `3.5.16`)
- `org.springframework.boot:spring-boot-starter-data-jpa` — Hibernate + Spring Data JPA repositories.
- `org.springframework.boot:spring-boot-starter-validation` — Jakarta Bean Validation (`@Valid`, `@NotBlank`, `@Min`, `@Pattern`, etc.).

### `catalog-service/src/main/resources/application.yml` Additions
```yaml
  jpa:
    open-in-view: false
    hibernate:
      ddl-auto: validate
```
- Flyway remains the sole schema authority (`V1__init.sql` is never modified; existing `CatalogSchemaMigrationTest` remains valid because it asserts version `1` exists and Flyway rerun applies `0` additional migrations).

---

## 2. New Flyway Migration: `V2__idempotency_key.sql`

```sql
CREATE TABLE idempotency_key (
    key               VARCHAR(128) NOT NULL,
    operation         VARCHAR(64)  NOT NULL,
    request_hash      CHAR(64)     NOT NULL,
    status            VARCHAR(16)  NOT NULL,
    response_status   INT          NULL,
    response_location VARCHAR(255) NULL,
    response_body     JSONB        NULL,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    expires_at        TIMESTAMPTZ  NOT NULL DEFAULT (now() + INTERVAL '24 hours'),

    PRIMARY KEY (key, operation),
    CONSTRAINT chk_idem_key_not_blank       CHECK (btrim(key) <> ''),
    CONSTRAINT chk_idem_operation_not_blank CHECK (btrim(operation) <> ''),
    CONSTRAINT chk_idem_status_valid        CHECK (status IN ('IN_PROGRESS', 'COMPLETED'))
);

CREATE INDEX idx_idempotency_key_expires_at ON idempotency_key (expires_at);
```

### Atomic Idempotency, Fingerprinting & Replay Semantics
- **Key validation:** Required non-blank `Idempotency-Key` header on all 4 write endpoints (`POST /products`, `PUT /products/{id}`, `DELETE /products/{id}`, `POST /categories`), trimmed length `1..128`, printable ASCII (`^[\x21-\x7E]{1,128}$`). Invalid/missing → `400 Bad Request` (`MISSING_IDEMPOTENCY_KEY` / `INVALID_IDEMPOTENCY_KEY`).
- **Request fingerprinting:** SHA-256 hex digest of canonical JSON containing `(httpMethod, operation, resourceId, canonicalPayload, expectedVersion)`.
- **Atomic claim & single transaction (no check-then-insert race, no stuck keys):**
  1. Inside the `@Transactional` write method, execute `INSERT INTO idempotency_key (key, operation, request_hash, status) VALUES (?, ?, ?, 'IN_PROGRESS') ON CONFLICT (key, operation) DO NOTHING`.
  2. If a concurrent duplicate arrives while Tx1 is uncommitted, PostgreSQL's primary-key lock blocks Tx2 until Tx1 commits or rolls back—eliminating check-then-insert races.
  3. **If `rowsInserted == 1`:** Run the business mutation, `saveAndFlush(...)` (so `@Version` increments and DB constraints fire inside the transaction), update the `idempotency_key` row to `COMPLETED` with `response_status`, `response_location`, and serialized `response_body`, and commit atomically. If any exception occurs, the entire transaction rolls back—**no stuck `IN_PROGRESS` key is ever left behind**.
  4. **If `rowsInserted == 0` (replay before business checks):** Load the committed row for `(key, operation)` **before** running stale-version or inactive-product checks:
     - If `request_hash` differs → `409 Conflict` (`IDEMPOTENCY_CONFLICT`).
     - If `status == COMPLETED` → replay exact `response_status`, `Location` header (when present), and `response_body` (or empty body for `204 No Content`). Retrying a succeeded `PUT` or `DELETE` replays cleanly instead of failing on incremented version or `INACTIVE` status.
- **Retention & future principal scoping:** `expires_at` defaults to 24 hours (indexed for future scheduled cleanup). Once authentication is added at `api-gateway`, the PK will be extended to `(principal_id, key, operation)` to isolate keys per caller.

---

## 3. REST API Contracts & Business Semantics

| Endpoint | Header | Success | Error Codes |
| :--- | :--- | :--- | :--- |
| `POST /products` | `Idempotency-Key` (req) | `201 Created`, `Location: /products/{id}`, `ProductResponse` | `400` validation/currency/SKU/header, `404` missing category, `409` duplicate SKU or idempotency conflict |
| `GET /products/{id}` | — | `200 OK`, `ProductResponse` (`ACTIVE` only) | `400` invalid UUID, `404` missing or `INACTIVE` |
| `PUT /products/{id}` | `Idempotency-Key` (req) | `200 OK`, `ProductResponse` (actual incremented `version`) | `400` validation/missing version, `404` missing product/category, `409` stale version, `INACTIVE` product, duplicate SKU, or idempotency conflict |
| `DELETE /products/{id}` | `Idempotency-Key` (req) | `204 No Content` (soft-delete `ACTIVE → INACTIVE`; repeated delete of existing `INACTIVE` returns `204` without mutating `updated_at`/`version`) | `400` invalid UUID/header, `404` missing product, `409` idempotency conflict |
| `GET /products` | — | `200 OK`, `PagedResponse<ProductResponse>` (`ACTIVE` only) | `400` invalid `categoryId`, `page < 0`, `size < 1` or `> 100`, or non-allowlisted `sort` |
| `POST /categories` | `Idempotency-Key` (req) | `201 Created`, `Location: /categories/{id}`, `CategoryResponse` | `400` validation/header, `404` missing parent category, `409` duplicate sibling/root name or idempotency conflict |
| `GET /categories` | — | `200 OK`, `List<CategoryResponse>` (flat JSON array ordered by `name ASC, id ASC`) | — |

### Hibernate Mapping, Optimistic Locking & Error Handling
- **Exact PostgreSQL Type Alignment (`ddl-auto: validate`):**
  - `ProductEntity`: `UUID id`, `String sku` (`VARCHAR(64)`), `String name` (`VARCHAR(200)`), `String description` (`TEXT`), `long priceCents` (`BIGINT`), `String currency` (`CHAR(3)`, `columnDefinition = "char(3)"`), `UUID categoryId`, `@Enumerated(EnumType.STRING) ProductStatus status` (`VARCHAR(16)`), `@Version Long version` (`BIGINT`), `Instant createdAt` & `Instant updatedAt` (`TIMESTAMPTZ`).
  - `CategoryEntity`: `UUID id`, `String name` (`VARCHAR(120)`), `UUID parentId`.
- **Optimistic Locking & `updated_at`:** `PUT /products/{id}` requires `@NotNull @Min(0) Long version`. Service checks `entity.getVersion().equals(request.version())` (throwing `409 OPTIMISTIC_LOCK_CONFLICT` if stale), updates fields + `updatedAt = Instant.now()`, and calls `saveAndFlush(...)` so JPA `@Version` increments and concurrent updates fail with `ObjectOptimisticLockingFailureException` → `409 OPTIMISTIC_LOCK_CONFLICT`.
- **Pagination & Sorting:** Zero-based `page` (default `0`), `size` (default `20`, min `1`, max `100`). Allowlisted `sort` fields: `createdAt`, `priceCents`, `name`, `sku` (`field,asc|desc`, default `createdAt,desc`), always appending deterministic `id` tie-breaker.
- **RFC 9457 `ProblemDetail` (`GlobalExceptionHandler`):** Maps `400`, `404`, `409` (including PostgreSQL `PSQLException` constraint names `uq_product_sku` → `DUPLICATE_SKU`, `uq_category_parent_name` → `DUPLICATE_CATEGORY`), and generic `500` without leaking internal details.

---

## 4. Implementation Checkpoints (27 files)

Implementation will proceed in **4 small, verifiable checkpoints**:

1. **Checkpoint 1 — Persistence & Schema (`V2` + Entities + Repositories):**
   - `catalog-service/pom.xml`, `catalog-service/src/main/resources/application.yml`, `V2__idempotency_key.sql`, `ProductStatus`, `CategoryEntity`, `ProductEntity`, `IdempotencyKeyEntity`, `IdempotencyKeyId`, `CategoryRepository`, `ProductRepository`, `IdempotencyKeyRepository`.
   - *Verify:* `./mvnw -pl catalog-service -am test` (confirms Flyway V1+V2, Hibernate `ddl-auto=validate`, and existing `CatalogSchemaMigrationTest` pass).
2. **Checkpoint 2 — DTOs, Error Handling, Services & Unit Tests:**
   - `CreateCategoryRequest`, `CategoryResponse`, `CreateProductRequest`, `UpdateProductRequest`, `ProductResponse`, `PagedResponse`, `CatalogException`, `GlobalExceptionHandler`, `IdempotencyService`, `CategoryService`, `ProductService`, `ProductServiceTest` (JUnit 5 + Mockito).
   - *Verify:* `./mvnw -pl catalog-service -am test`.
3. **Checkpoint 3 — REST Controllers & Runnable HTTP Samples:**
   - `CategoryController`, `ProductController`, `docs/api/catalog.http`.
   - *Verify:* `./mvnw -pl catalog-service -am test-compile`.
4. **Checkpoint 4 — Testcontainers Integration & Concurrency Tests + Full Verification:**
   - `CatalogRepositoryTest`, `CategoryServiceTest`, `IdempotencyServiceTest`, `CatalogApiIntegrationTest`, `CatalogConcurrencyIntegrationTest`, `docs/api/catalog.http`.
   - *Verify:* `./mvnw -pl catalog-service -am verify`, `./mvnw clean verify`, and local `catalog-service` startup against `catalog_db` (`/actuator/health` + `/actuator/prometheus`).

---

## 5. Implementation Results & Verification Summary (Completed)

### Local Runtime Configuration & Startup
- **Service Port:** `8081` (`http://127.0.0.1:8081`)
- **Designated Local PostgreSQL:** `flashcart-postgres-1` (`postgres:16.16-alpine`) on host **`127.0.0.1:5436`**, database `catalog_db`
- **Environment Variables** (`catalog-service/src/main/resources/application.yml`, populated from local `.env`):
  - `POSTGRES_PORT` (default `5436`)
  - `CATALOG_DB_URL` (default `jdbc:postgresql://127.0.0.1:${POSTGRES_PORT:5436}/catalog_db`)
  - `CATALOG_DB_USER` (default `catalog_user`)
  - `CATALOG_DB_PASSWORD` (from `.env`)
- **Startup Command:**
  ```bash
  make up
  set -a && source .env && set +a && ./mvnw -pl catalog-service spring-boot:run
  ```
- **Runnable API Samples:** `docs/api/catalog.http` (IntelliJ HTTP Client covering all 7 endpoints, dynamic IDs/versions, unique idempotency keys, replay, validation, duplicate SKU/category, stale updates, pagination, soft deletion, and Actuator endpoints).

### Verified Test Results
- **`./mvnw -pl catalog-service -am verify`:** **83/83 passed** (0 failures, 0 errors, 0 skipped):
  - `CatalogServiceApplicationTests` + `CatalogSchemaMigrationTest`: 7/7 (Flyway V1/V2 + Hibernate `ddl-auto: validate` + DB constraints)
  - `CatalogRepositoryTest`: 5/5 (PostgreSQL 16 Testcontainers: composite PK, `JSONB`, atomic `tryClaim`, rollback, `expires_at` metadata, repository filters/sorting)
  - `CategoryServiceTest`: 6/6, `ProductServiceTest`: 6/6, `IdempotencyServiceTest`: 6/6
  - `CategoryControllerTest`: 9/9, `ProductControllerTest`: 23/23 (`@WebMvcTest` + `@MockitoBean`)
  - `CatalogApiIntegrationTest`: 5/5 (all 7 REST endpoints end-to-end against PostgreSQL 16)
  - `CatalogConcurrencyIntegrationTest`: 16/16 (5 concurrent race scenarios × 3 `@RepeatedTest` repetitions + 1 post-flush pre-commit rollback test)
- **`./mvnw clean verify` (all 9 modules):** **89/89 passed** (83 in `catalog-service` + 1 context test in each of the 6 other services; 0 failures, 0 errors, 0 skipped).
- **Local `catalog-service` Runtime Verification (`127.0.0.1:8081` → `127.0.0.1:5436/catalog_db`):**
  - Flyway `flyway_schema_history`: V1 (`init`) and V2 (`idempotency key`) both applied (`success = t`).
  - Hibernate `ddl-auto: validate`: passed on startup.
  - `/actuator/health`: `200 OK` (`{"status":"UP"}`).
  - `/actuator/prometheus`: `200 OK` (exposing JVM, HikariCP, and HTTP server metrics).
  - Isolated API smoke test (`POST`/`GET` categories + replay, `POST`/`GET`/`PUT`/`DELETE` products, stale version `409`, inactive `404`): all assertions passed while preserving existing development data; service stopped cleanly afterward.

### Engineering Decisions, Deviations & Known Limitations
- **Test Split & Concurrency Harness (Deviation from initial file count):** Split integration tests into focused suites (`CatalogRepositoryTest`, `CatalogApiIntegrationTest`, `CatalogConcurrencyIntegrationTest`) and added `CategoryServiceTest`, `IdempotencyServiceTest`, `CategoryControllerTest`, and `ProductControllerTest` for cleaner isolation. `CatalogConcurrencyIntegrationTest` uses a test-only JDK `Proxy` `BeanPostProcessor` (because `@MockitoSpyBean` cannot invoke `callRealMethod()` on Spring Data JPA interface proxies) with bounded HTTP/latch/barrier/executor timeouts while preserving `@Transactional` advice on services.
- **UUID Tie-Breaker Ordering:** PostgreSQL orders `UUID` columns as unsigned 128-bit values, whereas Java's `UUID.compareTo` compares signed `long`s; tests use `Comparator.comparing(UUID::toString)` to match PostgreSQL ordering.
- **Known Limitations:**
  - `idempotency_key.expires_at` is **metadata only** (defaulted to `created_at + 24 hours` and indexed; 24-hour expiration enforcement and scheduled cleanup are not yet implemented and are deferred).
  - Transactional outbox recording and Kafka event publishing are **not yet implemented** (deferred to Prompt 1.3; `search-service` does not synchronize with catalog writes yet).
  - Multi-threaded `@RepeatedTest(3)` runs reduce flake risk in `CatalogConcurrencyIntegrationTest` but cannot guarantee zero flakiness across all host/CI schedulers.
  - Per-caller principal scoping (`(principal_id, key, operation)`) is deferred until authentication is added at `api-gateway`.
