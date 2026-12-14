# Phase 1 — Catalog Service Database Schema (`p1-schema`)

## Why This Design

Before writing any JPA entities, repositories, or REST endpoints for `catalog-service`, we design and lock in the database schema first using **Flyway**:
- **Schema as versioned code:** Every table, constraint, and index lives in `V1__init.sql` so local dev, Testcontainers, and production apply the exact same DDL. Hibernate schema generation (`ddl-auto`) is never enabled.
- **Database-enforced invariants:** Even if a future bug bypasses application validation, PostgreSQL rejects negative prices, blank fields, malformed SKUs, invalid currencies/statuses, broken foreign keys, non-object outbox payloads, and direct category self-references at the storage layer.
- **Transactional Outbox from day one:** Including `outbox_event` in `V1__init.sql` prepares reliable event publishing to Kafka (and downstream `search-service`) without the dual-write failure mode.
- **Zero premature business logic:** No JPA entities, repositories, controllers, services, or Kafka publishers are added in this task.

---

## 1. Entity-Relationship Diagram

```mermaid
erDiagram
    category {
        UUID id PK
        VARCHAR_120 name
        UUID parent_id FK "nullable, self-ref, RESTRICT"
    }

    product {
        UUID id PK
        VARCHAR_64 sku UK "canonical uppercase"
        VARCHAR_200 name
        TEXT description
        BIGINT price_cents ">= 0"
        CHAR_3 currency "ISO-4217, explicit"
        UUID category_id FK "RESTRICT"
        VARCHAR_16 status "ACTIVE | INACTIVE"
        BIGINT version ">= 0, optimistic lock"
        TIMESTAMPTZ created_at
        TIMESTAMPTZ updated_at
    }

    outbox_event {
        UUID id PK
        VARCHAR_64 aggregate_type
        UUID aggregate_id
        VARCHAR_128 event_type
        JSONB payload "JSON object"
        TIMESTAMPTZ created_at
        TIMESTAMPTZ published_at "nullable"
    }

    category |o--o{ category : "parent_id (0..1 parent, 0..N children)"
    category ||--o{ product : "category_id (1 category, 0..N products)"
    product ||..o{ outbox_event : "aggregate_id (logical, no FK)"
```

*(Note: `outbox_event.aggregate_id` intentionally has **no** foreign key to `product` or `category` so outbox records can represent multiple aggregate types and remain intact if an aggregate is ever deleted.)*

---

## 2. Data Dictionary & Constraints

### UUID Generation Strategy
- Primary keys use `UUID` with `DEFAULT gen_random_uuid()` (built-in to PostgreSQL 16; no `uuid-ossp` extension required).
- In later Phase 1 tasks, application code may supply application-generated UUIDs while the database default guarantees valid UUIDs for direct SQL inserts and migrations.

### Table 1: `category`

| Column | Type | Nullable | Default | Constraints |
| :--- | :--- | :--- | :--- | :--- |
| `id` | `UUID` | `NOT NULL` | `gen_random_uuid()` | `PRIMARY KEY` |
| `name` | `VARCHAR(120)` | `NOT NULL` | — | `CONSTRAINT chk_category_name_not_blank CHECK (btrim(name) <> '')` |
| `parent_id` | `UUID` | `NULL` | `NULL` | `CONSTRAINT fk_category_parent REFERENCES category(id) ON DELETE RESTRICT`, `CONSTRAINT chk_category_no_self_ref CHECK (parent_id IS NULL OR parent_id <> id)` |

- **Additional table constraint:** `CONSTRAINT uq_category_parent_name UNIQUE NULLS NOT DISTINCT (parent_id, name)` (PostgreSQL 15+ feature preventing duplicate sibling category names, including duplicate root categories where `parent_id IS NULL`).

### Table 2: `product`

| Column | Type | Nullable | Default | Constraints |
| :--- | :--- | :--- | :--- | :--- |
| `id` | `UUID` | `NOT NULL` | `gen_random_uuid()` | `PRIMARY KEY` |
| `sku` | `VARCHAR(64)` | `NOT NULL` | — | `CONSTRAINT uq_product_sku UNIQUE`, `CONSTRAINT chk_product_sku_format CHECK (sku ~ '^[A-Z0-9][A-Z0-9_-]{1,63}$')` |
| `name` | `VARCHAR(200)` | `NOT NULL` | — | `CONSTRAINT chk_product_name_not_blank CHECK (btrim(name) <> '')` |
| `description` | `TEXT` | `NOT NULL` | `''` | — |
| `price_cents` | `BIGINT` | `NOT NULL` | — | `CONSTRAINT chk_product_price_non_negative CHECK (price_cents >= 0)` |
| `currency` | `CHAR(3)` | `NOT NULL` | *(none — explicit)* | `CONSTRAINT chk_product_currency_supported CHECK (currency IN ('USD', 'EUR', 'GBP', 'INR'))` |
| `category_id` | `UUID` | `NOT NULL` | — | `CONSTRAINT fk_product_category REFERENCES category(id) ON DELETE RESTRICT` |
| `status` | `VARCHAR(16)` | `NOT NULL` | `'ACTIVE'` | `CONSTRAINT chk_product_status_valid CHECK (status IN ('ACTIVE', 'INACTIVE'))` |
| `version` | `BIGINT` | `NOT NULL` | `0` | `CONSTRAINT chk_product_version_non_negative CHECK (version >= 0)` |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | `now()` | — |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL` | `now()` | — |

### Table 3: `outbox_event`

| Column | Type | Nullable | Default | Constraints |
| :--- | :--- | :--- | :--- | :--- |
| `id` | `UUID` | `NOT NULL` | `gen_random_uuid()` | `PRIMARY KEY` |
| `aggregate_type` | `VARCHAR(64)` | `NOT NULL` | — | `CONSTRAINT chk_outbox_aggregate_type_not_blank CHECK (btrim(aggregate_type) <> '')` |
| `aggregate_id` | `UUID` | `NOT NULL` | — | — |
| `event_type` | `VARCHAR(128)` | `NOT NULL` | — | `CONSTRAINT chk_outbox_event_type_not_blank CHECK (btrim(event_type) <> '')` |
| `payload` | `JSONB` | `NOT NULL` | — | `CONSTRAINT chk_outbox_payload_object CHECK (jsonb_typeof(payload) = 'object')` |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | `now()` | — |
| `published_at` | `TIMESTAMPTZ` | `NULL` | `NULL` | — |

---

## 3. Key Engineering Decisions

### Category Hierarchy, Deletion, Case Sensitivity & Concurrency-Safe Cycle Prevention
- **Self-referencing tree:** `category.parent_id` references `category.id` (`NULL` = root category).
- **Category-name case sensitivity:** `category.name` is stored **case-sensitively** (`uq_category_parent_name` compares exact strings); if case-insensitive sibling uniqueness is desired later, normalization will be handled in the service layer.
- **Restricted deletion (`ON DELETE RESTRICT`):** Deleting a category that still has subcategories or products is rejected by PostgreSQL, preventing accidental orphaned products or cascading wipes.
- **Direct self-reference:** Blocked in SQL via `chk_category_no_self_ref` (`parent_id IS NULL OR parent_id <> id`).
- **Concurrency-safe circular-reference prevention (later Phase 1 service layer):** Multi-hop cycles (`A → B → A`) cannot be enforced with a row-level `CHECK` constraint, and a naive read-then-write ancestor check is vulnerable to concurrent reparenting races (`Tx1: A→B`, `Tx2: B→A`). In the future service layer, reparenting will acquire row locks (`SELECT ... FOR UPDATE` in deterministic UUID order across the affected chain, or a transaction-scoped advisory lock) before walking ancestors with a recursive CTE.

### Canonical SKU Policy
- `chk_product_sku_format` enforces `sku ~ '^[A-Z0-9][A-Z0-9_-]{1,63}$'` (2–64 characters, uppercase ASCII letters/digits/hyphens/underscores, starting with alphanumeric, no whitespace).
- Combined with `uq_product_sku`, this guarantees case-normalized, URL-safe SKUs with a single B-tree unique index.

### Money, Timestamps & Optimistic Locking
- **Integer minor units (`price_cents BIGINT` → Java `long`):** Avoids IEEE-754 floating-point rounding errors. `currency CHAR(3)` has **no default**—callers must specify an explicit supported ISO-4217 code (`USD`, `EUR`, `GBP`, `INR`) so products can never be silently mispriced in the wrong currency.
- **Timestamps (`TIMESTAMPTZ` → Java `Instant`):** Stored in UTC internally by PostgreSQL. `created_at` and `updated_at` default to `now()` on insert; in later Phase 1 tasks, `updated_at` will be maintained by application-level auditing (`@LastModifiedDate` / explicit service update) rather than a hidden database trigger.
- **Optimistic locking (`version BIGINT`):** Maps directly to JPA `@Version` in a later Phase 1 task so concurrent updates fail fast with `OptimisticLockException` instead of silently overwriting each other.

---

## 4. Indexing Strategy (Zero Redundant Indexes)

| Index | Table & Columns | Purpose |
| :--- | :--- | :--- |
| `category_pkey`, `product_pkey`, `outbox_event_pkey` | `(id)` | Primary key lookups (auto-created). |
| `uq_product_sku` | `product (sku)` | Enforces unique SKU and serves exact SKU lookups. **No separate SKU index.** |
| `uq_category_parent_name` | `category (parent_id, name)` | Enforces unique sibling/root names and serves `parent_id` lookups (leftmost prefix). **No separate `parent_id`-only index.** |
| `idx_product_category_created` | `product (category_id, created_at DESC, id DESC)` | Serves category-filtered product listings with stable keyset/offset pagination, and covers `category_id` FK lookups (leftmost prefix). |
| `idx_product_status_created` | `product (status, created_at DESC, id DESC)` | Serves active-catalog browsing (`WHERE status = 'ACTIVE' ORDER BY created_at DESC, id DESC`). |
| `idx_outbox_event_unpublished` | `outbox_event (created_at, id) WHERE published_at IS NULL` | **Partial index** for the outbox relay poller. Stays compact even when millions of published rows accumulate. |

---

## 5. Transactional Outbox & Proposed `ProductChanged` Event Contract

- **Why Transactional Outbox:** Writing to PostgreSQL and publishing to Kafka are two separate distributed systems—without an outbox, a crash between DB commit and Kafka publish causes permanent drift (dual-write problem). Writing `product` + `outbox_event` in the **same PostgreSQL ACID transaction** guarantees atomicity.
- **Ordering Caveat Under Concurrency:** Polling unpublished rows by `(created_at, id)` and keying Kafka by `aggregate_id` provides best-effort ordering, **not strict `aggregateVersion` ordering under concurrent transactions** (two concurrent transactions can acquire `now()` in one order and commit in the opposite order). Therefore, downstream consumers **must** rely on **at-least-once delivery + version-aware idempotency** (deduplicating by `eventId` and ignoring any event whose `aggregateVersion <= lastAppliedVersion`).
- **Alignment with Existing `EventEnvelope<T>` ([EventEnvelope.java](file:///Users/arya/Desktop/FlashKart/common/src/main/java/com/flashcart/common/event/EventEnvelope.java)):**
  - Existing record fields: `UUID eventId`, `String eventType`, `String source`, `Instant occurredAt`, `T payload`.
  - Because `EventEnvelope<T>` does not carry `schemaVersion` or `aggregateVersion`, both will be stored inside `outbox_event.payload` (enforced as a JSON object via `chk_outbox_payload_object`) and mapped into the future `ProductChanged` payload record in a later Phase 1 task:
    - `schemaVersion` (`int`, e.g. `1`)
    - `aggregateVersion` (`long`, from `product.version`)
    - `changeType` (`CREATED | UPDATED | DEACTIVATED`)
    - `productId`, `sku`, `name`, `description`, `priceCents`, `currency`, `categoryId`, `status`
  - *No event classes or Kafka publishers are implemented in this task.*

---

## 6. Datasource Configuration & Planned Files (6 files)

### Environment-Based Datasource Configuration (`catalog-service/src/main/resources/application.yml`)
- `spring.datasource.url: ${CATALOG_DB_URL:jdbc:postgresql://127.0.0.1:${POSTGRES_PORT:5436}/catalog_db}`
- `spring.datasource.username: ${CATALOG_DB_USER:catalog_user}`
- `spring.datasource.password: ${CATALOG_DB_PASSWORD:}` *(no hardcoded password)*
- `spring.flyway.enabled: true`
- **How root `.env` reaches the Java process:** Spring Boot does not auto-load `.env` files by default. When running `catalog-service` locally against Docker Compose PostgreSQL, export `.env` into the shell first (`set -a; source .env; set +a`), which populates `POSTGRES_PORT`, `CATALOG_DB_USER`, and `CATALOG_DB_PASSWORD`.

### Dependencies to Add in `catalog-service/pom.xml`
- `org.springframework.boot:spring-boot-starter-jdbc` — HikariCP `DataSource` and `JdbcTemplate` (**no JPA/Hibernate yet**).
- `org.flywaydb:flyway-core` + `org.flywaydb:flyway-database-postgresql` — executes `V1__init.sql` and manages `flyway_schema_history`.
- `org.postgresql:postgresql` (`runtime`) — PostgreSQL JDBC driver.
- `org.springframework.boot:spring-boot-testcontainers`, `org.testcontainers:junit-jupiter`, `org.testcontainers:postgresql` (`test`) — ephemeral `postgres:16.16-alpine` (`linux/arm64`) containers for automated tests, completely isolated from the local dev database.

### Complete File List (6 files)
1. `docs/plans/p1-schema.md` *(this plan)*
2. `catalog-service/pom.xml` *(add minimal JDBC, Flyway, PostgreSQL, and Testcontainers dependencies)*
3. `catalog-service/src/main/resources/application.yml` *(add env-driven `spring.datasource.*` and `spring.flyway.enabled: true`)*
4. `catalog-service/src/main/resources/db/migration/V1__init.sql` *(Flyway migration creating `category`, `product`, `outbox_event`, all named constraints, and all indexes)*
5. `catalog-service/src/test/java/com/flashcart/catalog/CatalogServiceApplicationTests.java` *(update with `@Testcontainers` + `@ServiceConnection` `postgres:16.16-alpine` so context-load never depends on local Postgres)*
6. `catalog-service/src/test/java/com/flashcart/catalog/CatalogSchemaMigrationTest.java` *(Testcontainers PostgreSQL 16 integration test)*

*(Note: `infra/postgres/init.sql` is **not** modified—Flyway is the sole schema authority.)*

---

## 7. Verification Strategy & Commands

### Automated Testcontainers Suite (`CatalogSchemaMigrationTest`)
- Runs against an isolated `postgres:16.16-alpine` (`linux/arm64`) Testcontainer (zero dependency on local Docker Compose Postgres).
- Verifies:
  1. Fresh `V1__init.sql` migration succeeds and `flyway_schema_history` records version `1`.
  2. Re-running `flyway.migrate()` succeeds and applies **zero** additional migrations (`migrationsExecuted == 0`).
  3. All 3 tables, expected columns, named constraints, and indexes (including partial index `idx_outbox_event_unpublished` with `WHERE (published_at IS NULL)`) exist in `information_schema` / `pg_indexes`.
  4. Valid inserts succeed for root/child categories, products, and JSONB object outbox events.
  5. Every declared constraint rejects invalid data with specific PostgreSQL SQLSTATEs (`23505` unique, `23514` check, `23503` FK) and constraint names:
     - Duplicate root category name & duplicate sibling category name (`uq_category_parent_name`)
     - Blank `category.name`, `product.name`, `outbox_event.aggregate_type`, `outbox_event.event_type`
     - Duplicate SKU (`uq_product_sku`) and malformed SKU (lowercase, whitespace, special chars, 1-char) (`chk_product_sku_format`)
     - Negative `price_cents` (`chk_product_price_non_negative`), unsupported `currency` (`chk_product_currency_supported`), invalid `status` (`chk_product_status_valid`), negative `version` (`chk_product_version_non_negative`)
     - Invalid `product.category_id` FK (`fk_product_category`) and `category.parent_id` self-reference (`chk_category_no_self_ref`)
     - Restricted deletion (`ON DELETE RESTRICT`) when deleting a parent category with children (`fk_category_parent`) or a category with products (`fk_product_category`)
     - Non-object JSONB outbox payload (`[]`, `"text"`) (`chk_outbox_payload_object`)

### Verification Commands
```bash
# 1. Automated build + all unit & Testcontainers migration tests (isolated from local DB)
./mvnw clean verify

# 2. Local Flyway verification against Docker Compose catalog_db (port 5436)
set -a; source .env; set +a
java -jar catalog-service/target/catalog-service-0.0.1-SNAPSHOT.jar &
PID=$!
sleep 4
curl -sf http://127.0.0.1:8081/actuator/health && echo ""
docker compose -p flashcart --env-file .env -f infra/docker-compose.yml exec -T -e PGPASSWORD="$CATALOG_DB_PASSWORD" postgres \
  psql -h 127.0.0.1 -U "$CATALOG_DB_USER" -d catalog_db -c "\dt" -c "SELECT version, description, success FROM flyway_schema_history;"
kill $PID
```
