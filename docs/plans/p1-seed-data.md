# Phase 1 — Deterministic Catalog Seed Profile (`p1-seed-data`)

## Why This Architecture

Before building `search-service` (Phase 2 Elasticsearch indexing and faceted search) or load-testing pagination and outbox throughput, `catalog-service` needs a realistic, repeatable dataset of **10,000 products across 50 categories**.

Key design principles:
- **Explicit Development-Only Activation:** Guarded by **both** `@Profile("seed")` and `@ConditionalOnProperty(name = "flashcart.seed.enabled", havingValue = "true")`, so production and default test runs can never accidentally seed data.
- **JDBC Batched Inserts Over JPA Loops:** Using `JdbcTemplate.batchUpdate(...)` in configurable chunks (default `500`) avoids Hibernate first-level cache bloat and achieves high throughput (thousands of rows/sec) while respecting every PostgreSQL `V1__init.sql` constraint.
- **Atomic Product + Outbox Recording:** Each batch inserts missing `product` rows and their matching `ProductCreated` `outbox_event` rows inside the **same PostgreSQL `@Transactional` boundary**—no direct `KafkaTemplate` publishing and no unnecessary `idempotency_key` rows.
- **Deterministic & Safe to Re-Run:** Deterministic UUIDs (`UUID.nameUUIDFromBytes`), fixed-seed `Random`, and pre-insert existence checks + `ON CONFLICT DO NOTHING` guarantee zero duplicates on repeated runs while preserving all pre-existing development data (never `TRUNCATE` or `DELETE`).

---

## 1. Dataset Design (50 Categories, 10,000 Products)

### Categories (50 total: 10 Roots + 40 Subcategories)
- **10 Root Categories** (`parent_id = NULL`): Electronics, Computers, Audio, Smart Home, Gaming, Home & Kitchen, Fitness, Books, Apparel, Office.
- **40 Child Categories** (4 per root, referencing their deterministic root `parent_id`): e.g., Smartphones, Tablets, Cameras, Wearables under Electronics; Laptops, Desktops, Monitors, Storage under Computers; etc.
- Deterministic IDs: `UUID.nameUUIDFromBytes("flashcart:seed:category:" + index)`.
- Inserted roots first, then children, respecting `fk_category_parent` and `uq_category_parent_name`.

### Products (10,000 total) & Outbox Events (10,000 `ProductCreated`)
- Distributed evenly across all 50 categories (`200` products per category).
- **Deterministic fields** (seeded with `new Random(20260101L)`):
  - `id`: `UUID.nameUUIDFromBytes("flashcart:seed:product:" + i)` (`1..10_000`)
  - `sku`: `String.format("SEED-%05d", i)` (`SEED-00001` .. `SEED-10000`, satisfies `chk_product_sku_format`)
  - `name`: realistic brand + adjective + category noun + model code (e.g., `"Nova Pro Wireless Headphones X42"`)
  - `description`: realistic concise product description
  - `price_cents`: deterministic range `499`–`249999` (`>= 0`)
  - `currency`: deterministic distribution across supported ISO-4217 codes (`USD`, `EUR`, `GBP`, `INR`)
  - `status`: `ACTIVE`, `version`: `0`
- **Matching `outbox_event` row** (per newly inserted product):
  - `id`: `UUID.nameUUIDFromBytes("flashcart:seed:outbox:created:" + i)` (matches `EventEnvelope.eventId`)
  - `aggregate_type`: `"Product"`
  - `aggregate_id`: `product.id`
  - `event_type`: `"ProductCreated"`
  - `payload`: serialized `EventEnvelope<ProductEventPayload>` (`schemaVersion = 1`, `aggregateVersion = 0`, full `ProductSnapshot`) via `CAST(? AS jsonb)`
  - `published_at`: `NULL` (picked up asynchronously by `OutboxRelayScheduler` when enabled; `CatalogSeedRunner` never touches Kafka)

---

## 2. Batching, Atomicity & Idempotent Re-Run Strategy

```mermaid
flowchart LR
    A["CommandLineRunner (seed profile + enabled=true)"] --> B["Seed 50 Categories (roots then children, ON CONFLICT DO NOTHING)"]
    B --> C["Loop batches of 500 products (1..10,000)"]
    C --> D["@Transactional Batch"]
    D --> E["Query existing seeded product IDs/SKUs in batch"]
    E --> F["Filter to missing products only"]
    F --> G["Batch INSERT product (ON CONFLICT DO NOTHING)"]
    G --> H["Batch INSERT outbox_event (JSONB, ON CONFLICT DO NOTHING)"]
    H --> I["Commit batch & accumulate metrics"]
    I --> J["Log elapsed time, counts, and throughput (products/sec, rows/sec)"]
```

- **Why filter existing products before inserting outbox rows:** If a seed run is repeated after previously published `outbox_event` rows were archived/deleted, checking existing `product` IDs/SKUs ensures we never emit duplicate `ProductCreated` events for already-existing products.
- **No HTTP idempotency records:** Seeding bypasses HTTP controllers and `IdempotencyService`, leaving `idempotency_key` clean.
- **Throughput reporting:** Captures `System.nanoTime()` around the seed execution and logs + prints:
  - Categories inserted / skipped
  - Products inserted / skipped
  - Outbox events inserted
  - Total elapsed time (`ms` and `s`)
  - Throughput (`products/sec` and total `rows/sec` for `product + outbox_event`)

---

## 3. Configuration & Usage

### `SeedProperties` (`flashcart.seed.*`)
| Property | Default | Purpose |
| :--- | :--- | :--- |
| `flashcart.seed.enabled` | `false` | Explicit opt-in gate (must be `true` alongside `seed` profile) |
| `flashcart.seed.category-count` | `50` | Number of deterministic categories to generate |
| `flashcart.seed.product-count` | `10000` | Number of deterministic products to generate |
| `flashcart.seed.batch-size` | `500` | JDBC batch size per transaction |

### `application-seed.yml`
- Keeps `flashcart.seed.enabled: ${SEED_ENABLED:false}` (requires explicit opt-in even when `seed` profile is selected).
- Defaults `flashcart.outbox.relay.enabled: ${OUTBOX_RELAY_ENABLED:false}` during one-shot seeding so seeding does not flood Kafka unless explicitly enabled.

### Example Local Run Command (After Implementation)
```bash
set -a && source .env && set +a
./mvnw -pl catalog-service spring-boot:run \
  -Dspring-boot.run.profiles=seed \
  -Dspring-boot.run.arguments="--flashcart.seed.enabled=true"
```

---

## 4. Planned File List (9 files)

1. `docs/plans/p1-seed-data.md` *(this plan)*
2. `catalog-service/src/main/java/com/flashcart/catalog/seed/SeedProperties.java` *(new: Java `record` `@ConfigurationProperties`)*
3. `catalog-service/src/main/java/com/flashcart/catalog/seed/SeedResult.java` *(new: Java `record` holding counts, elapsed ms, throughput)*
4. `catalog-service/src/main/java/com/flashcart/catalog/seed/CatalogSeedDataGenerator.java` *(new: deterministic generator for 50 categories, 10,000 products, and `ProductCreated` payloads)*
5. `catalog-service/src/main/java/com/flashcart/catalog/seed/CatalogSeedService.java` *(new: `@Transactional` batched JDBC inserter + per-batch executor)*
6. `catalog-service/src/main/java/com/flashcart/catalog/seed/CatalogSeedRunner.java` *(new: `@Profile("seed")` + `@ConditionalOnProperty` `CommandLineRunner` printing timing and throughput)*
7. `catalog-service/src/main/java/com/flashcart/catalog/CatalogServiceApplication.java` *(modify: add `SeedProperties.class` to `@EnableConfigurationProperties`)*
8. `catalog-service/src/main/resources/application-seed.yml` *(new: development seed profile defaults)*
9. Tests:
   - `catalog-service/src/test/java/com/flashcart/catalog/seed/CatalogSeedDataGeneratorTest.java` *(new: unit tests for determinism, 50 categories, 10,000 valid SKUs/currencies/prices, valid `EventEnvelope<ProductEventPayload>`)*
   - `catalog-service/src/test/java/com/flashcart/catalog/CatalogSeedIntegrationTest.java` *(new: PostgreSQL 16 Testcontainers test verifying 50 categories, 10,000 products, 10,000 `ProductCreated` outbox events, pre-existing data preservation, idempotent re-run creating 0 duplicates, zero `idempotency_key` rows, and atomic batch rollback on failure)*

---

## 5. Verification Plan

1. **Unit tests:** `CatalogSeedDataGeneratorTest` verifies deterministic generation, valid category parent references, SKU regex compliance, supported currencies, non-negative prices, and JSON contract validity.
2. **PostgreSQL 16 Testcontainers integration test (`CatalogSeedIntegrationTest`):**
   - Pre-inserts a custom category and product to verify existing data is preserved untouched.
   - Runs `CatalogSeedService.seed()` (full 50 categories + 10,000 products) and asserts:
     - `category` count = `50 + 1` pre-existing
     - `product` count = `10,000 + 1` pre-existing
     - `outbox_event` count = `10,000` (`event_type = 'ProductCreated'`, `published_at IS NULL`, `id == payload->>'eventId'`, `aggregateVersion == 0`)
     - `idempotency_key` count = `0`
     - Non-zero throughput reported in `SeedResult`
   - Re-runs `CatalogSeedService.seed()` and asserts `categoriesInserted == 0`, `productsInserted == 0`, `outboxEventsInserted == 0`, and unchanged DB row counts.
   - Verifies batch atomicity: simulated failure during `outbox_event` batch insert rolls back the `product` batch insert in the same transaction.
   - Verifies `CatalogSeedRunner` is **not** registered when `seed` profile or `flashcart.seed.enabled=true` is absent.
3. **Full verification:**
   - `./mvnw -pl catalog-service -am verify`
   - `./mvnw clean verify`

---

## 6. Actual Implementation Results & Relay Publishing Instructions

### Concurrency & Conflict Safety Refinements
- **Concurrent seed protection:** Every category and product batch acquires a PostgreSQL transaction-scoped advisory lock (`SELECT pg_advisory_xact_lock(7461829301)`) so concurrent seed runs serialize per batch and never create duplicate or orphan outbox rows.
- **Conflicting ID/SKU detection:** Each batch queries `SELECT id, sku FROM product WHERE id = ANY(?) OR sku = ANY(?)` before inserting; matching `(id, sku)` pairs are skipped as already seeded, while mismatched ID/SKU collisions are logged as warnings, counted in `productsConflicted`, and skipped without overwriting existing data.

### Actual Verification Results
- **Unit & Integration Tests:**
  - `CatalogSeedDataGeneratorTest`: **2/2 passed** (determinism, 50-category hierarchy, 10,000 valid SKUs/currencies/prices, `EventEnvelope<ProductEventPayload>` contract).
  - `CatalogSeedIntegrationTest`: **5/5 passed** (runner disabled by default, 50 categories + 10,000 products + 10,000 `ProductCreated` outbox events preserving pre-existing data + idempotent re-run, SKU conflict preservation, concurrent seed runs with zero duplicates/orphans, atomic batch rollback on serialization failure).
  - **`./mvnw clean verify` (all 9 modules):** **121/121 passed** (`115` in `catalog-service` + `1` in each of the 6 other services; 0 failures, 0 errors, 0 skipped, `BUILD SUCCESS` in 3m 21s).
- **Local `catalog_db` (`127.0.0.1:5436`) Live Seed Runs:**
  - **Pre-seed baseline:** `category = 1`, `product = 1`, `outbox_event = 0`, `idempotency_key = 4` (Flyway V1 + V2 applied).
  - **Seed Run #1:** Inserted **50** categories, **10,000** products, **10,000** unpublished `ProductCreated` outbox events (`0` conflicted, `0` `idempotency_key` rows added) in **3,652 ms (3.65 s)** → **2,738.2 products/sec (5,490.1 total rows/sec)**.
  - **Seed Run #2 (idempotent re-run):** Inserted **0** categories (50 skipped), **0** products (10,000 skipped, 0 conflicted), **0** outbox events in **491 ms (0.49 s)**.
  - **Post-seed `catalog_db` totals:** `category = 51`, `product = 10,001`, `outbox_event (unpublished) = 10,000`, `idempotency_key = 4` (pre-existing development data preserved untouched).

### How to Re-Enable the Relay & Publish Seeded Events to Kafka
Because `application-seed.yml` defaults `flashcart.outbox.relay.enabled=false` during seeding, the 10,000 seeded `ProductCreated` events remain queued in `outbox_event` (`published_at IS NULL`) until you start `catalog-service` with the relay enabled (with Kafka running via `make up` on `127.0.0.1:9094`):
```bash
set -a && source .env && set +a
OUTBOX_RELAY_ENABLED=true OUTBOX_RELAY_BATCH_SIZE=200 OUTBOX_RELAY_POLL_INTERVAL_MS=500 \
  java -jar catalog-service/target/catalog-service-0.0.1-SNAPSHOT.jar
```
Monitor draining progress via `/actuator/prometheus` (`catalog_outbox_pending`, `catalog_outbox_published_total`, `catalog_outbox_publish_failed_total`) or PostgreSQL (`SELECT count(*) FROM outbox_event WHERE published_at IS NULL;`).
