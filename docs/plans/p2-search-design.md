# Phase 2 — Search Service Architecture & Indexing Design (`p2-search-design`)

> **Status:** Approved (Refined for Prompt 2.2) — ready for implementation.  
> **Approved Decisions:** Official Elasticsearch Java client (`co.elastic.clients:elasticsearch-java`); Kafka replay (`auto-offset-reset: earliest`) for initial Phase 2 indexing with keyset REST backfill deferred to a dedicated follow-up task.  
> **Scope:** Design only (`search-service` on port `8082`, Elasticsearch `8.17.4`, Kafka topic `catalog.product.v1`).  
> **Source of Truth:** PostgreSQL (`catalog_db`, owned exclusively by `catalog-service`). `search-service` is a **read-only user-facing projection** and accepts **no direct product mutations**.

---

## Why This Architecture (CQRS Read Projection)

Relational databases like PostgreSQL excel at transactional writes, foreign-key integrity, and optimistic locking (`@Version`), which makes `catalog-service` + PostgreSQL the right **system of record** for products. However, e-commerce search requires capabilities that relational `LIKE '%...%'` queries handle poorly at scale:

- **Full-text relevance ranking** (BM25 scoring, stemming, diacritic folding, boosting `name` matches over `description` matches).
- **Fast multi-facet filtering & aggregations** (category counts, price ranges, currency filters in milliseconds).
- **Independent read scaling** so heavy storefront search traffic never contends with catalog write transactions.

By applying **CQRS (Command Query Responsibility Segregation)**, `catalog-service` owns the write model and publishes versioned state-carried events (`ProductCreated`, `ProductUpdated`, `ProductDeactivated`) to Kafka (`catalog.product.v1`) via its transactional outbox. `search-service` consumes those events asynchronously and projects them into **Elasticsearch 8.17.4** as a disposable, rebuildable read model.

```mermaid
flowchart LR
    Client["Storefront / API Gateway"]
    Catalog["catalog-service (8081)"]
    PG["PostgreSQL (catalog_db)"]
    Kafka["Kafka (catalog.product.v1)"]
    Search["search-service (8082)"]
    ES["Elasticsearch 8.17.4 (alias: products)"]
    DLT["Kafka DLT (catalog.product.v1.dlt)"]

    Client -->|"POST/PUT/DELETE /products"| Catalog
    Catalog -->|"ACID tx: product + outbox_event"| PG
    PG -->|"Outbox relay"| Kafka
    Kafka -->|"Consumer group: search-service-indexer-v1"| Search
    Search -->|"Index with version_type=external"| ES
    Search -->|"Poison pills / unrecoverable"| DLT
    Client -->|"GET /search/products (read-only)"| Search
    Search -->|"Query alias: products (status=ACTIVE)"| ES
```

---

## 1. Index Mappings & Analyzer Design (`products_v1`)

### 1.1 Why Explicit Strict Mappings (`dynamic: "strict"`)

By default, Elasticsearch dynamically guesses field types on the first document it sees. In production, dynamic mapping causes subtle bugs: a UUID gets indexed as `text` (splitting on hyphens), a `long` might be inferred as `float` if a decimal slips in, or an unexpected field from a future event schema silently bloats cluster state.

Setting `"dynamic": "strict"` on `products_v1` enforces a **schema contract at the index boundary**: any unmapped field fails fast during integration tests rather than silently corrupting the index.

### 1.2 Custom Analysis Settings

| Component | Type | Configuration | Why |
| :--- | :--- | :--- | :--- |
| `product_text_analyzer` | Custom analyzer | Tokenizer: `standard`; Filters: `lowercase`, `asciifolding`, `porter_stem` | Normalizes casing (`"Keyboard"` -> `"keyboard"`), folds accents (`"Café"` -> `"cafe"`), and stems English plurals/inflections (`"keyboards"` / `"running"` match `"keyboard"` / `"run"`). |
| `sku_normalizer` | Custom normalizer | Filters: `lowercase`, `asciifolding` | Preserves SKU as a **single exact token** (does **not** split `"KBD-100"` on hyphens) while allowing case-insensitive exact lookups (`"kbd-100"` matches `"KBD-100"`). Original casing is preserved in `_source`. |

### 1.3 Field-by-Field Mapping & Justification

All 11 fields map 1:1 from `com.flashcart.common.event.catalog.ProductSnapshot`:

| Field | ES Type | Sub-fields / Analyzer | Justification |
| :--- | :--- | :--- | :--- |
| `id` | `keyword` | `index: true`, `doc_values: true` | Product UUID (also used as Elasticsearch document `_id`). Must **never** be tokenized (the `standard` analyzer would split UUIDs on `-`). Enables exact `ids`/`terms` lookups and consistent `_source` projection. |
| `sku` | `keyword` | `normalizer: "sku_normalizer"` | Exact product identifier (`KBD-100`, `SEED-00001`). Using `keyword` + lowercase normalizer keeps hyphens intact while supporting case-insensitive exact match filters and sorting. |
| `name` | `text` | `analyzer: "product_text_analyzer"`; sub-field `name.keyword` (`keyword`, `ignore_above: 256`, `normalizer: "sku_normalizer"`) | Primary full-text search target (boosted higher than `description`, e.g., `name^3`). The `.keyword` sub-field enables deterministic alphabetical sorting (`name.keyword:asc/desc`) and exact-title boosting without loading fielddata into JVM heap. |
| `description` | `text` | `analyzer: "product_text_analyzer"` (no `.keyword` sub-field) | Full-text search body. Descriptions can be long and are never sorted or aggregated as exact keywords, so omitting `.keyword` saves disk space and memory. |
| `priceCents` | `long` | Numeric 64-bit signed integer | Matches PostgreSQL `BIGINT` and Java `long`. Avoids IEEE-754 floating-point precision bugs (e.g., `$19.99`). Indexed in a Lucene BKD tree for fast range filters (`minPriceCents`..`maxPriceCents`), numeric sorting, and price-bucket aggregations. |
| `currency` | `keyword` | Exact 3-char ISO-4217 code (`USD`) | Filtered with `term` queries and aggregated with `terms` facets; never full-text searched. |
| `categoryId` | `keyword` | Exact UUID string | Used for `term`/`terms` filtering and category facet aggregations (`terms` agg). Must not be tokenized on UUID hyphens. |
| `status` | `keyword` | `ACTIVE` or `INACTIVE` | Used in a mandatory non-scoring `filter` clause (`term: { status: "ACTIVE" }`) on every user-facing search query so Elasticsearch caches the active-product bitset in its node query cache. |
| `version` | `long` | Mirrors `ProductSnapshot.version` / `aggregateVersion` | Stored in `_source` for observability, reconciliation against PostgreSQL `product.version`, and debugging (distinct from ES's metadata `_version`, which stores `aggregateVersion + 1`). |
| `createdAt` | `date` | `format: "strict_date_optional_time||epoch_millis"` | ISO-8601 UTC `Instant`. Supports sorting by newest arrivals (`createdAt:desc`) and date-range queries. |
| `updatedAt` | `date` | `format: "strict_date_optional_time||epoch_millis"` | ISO-8601 UTC `Instant`. Supports recency sorting, freshness diagnostics, and backfill verification. |

### 1.4 Concrete `products_v1` Index Definition

```json
{
  "settings": {
    "number_of_shards": 1,
    "number_of_replicas": 0,
    "refresh_interval": "1s",
    "analysis": {
      "normalizer": {
        "sku_normalizer": {
          "type": "custom",
          "filter": ["lowercase", "asciifolding"]
        }
      },
      "analyzer": {
        "product_text_analyzer": {
          "type": "custom",
          "tokenizer": "standard",
          "filter": ["lowercase", "asciifolding", "porter_stem"]
        }
      }
    }
  },
  "mappings": {
    "dynamic": "strict",
    "properties": {
      "id":          { "type": "keyword" },
      "sku":         { "type": "keyword", "normalizer": "sku_normalizer" },
      "name": {
        "type": "text",
        "analyzer": "product_text_analyzer",
        "fields": {
          "keyword": {
            "type": "keyword",
            "ignore_above": 256,
            "normalizer": "sku_normalizer"
          }
        }
      },
      "description": { "type": "text", "analyzer": "product_text_analyzer" },
      "priceCents":  { "type": "long" },
      "currency":    { "type": "keyword" },
      "categoryId":  { "type": "keyword" },
      "status":      { "type": "keyword" },
      "version":     { "type": "long" },
      "createdAt":   { "type": "date", "format": "strict_date_optional_time||epoch_millis" },
      "updatedAt":   { "type": "date", "format": "strict_date_optional_time||epoch_millis" }
    }
  }
}
```

> **Local vs. Production Settings:** `number_of_replicas: 0` is intentional for the local single-node Docker Compose cluster (`infra/docker-compose.yml`) so cluster health stays `green` instead of `yellow` (a single node cannot assign replica shards). Both `number_of_shards` and `number_of_replicas` will be externalized in `application.yml` so multi-node deployments can set `replicas >= 1`.

---

## 2. Versioned Indices, Aliases & Zero-Downtime Reindexing

### 2.1 Why Aliases Over Direct Index Names

Elasticsearch does **not** allow changing the analyzer, field type, or primary shard count of an existing index in place. For example, adding an `edge_ngram` autocomplete sub-field to `name` or scaling from 1 shard to 3 shards requires creating a new physical index (`products_v2`).

To decouple application code from physical index versions:

- **Physical indices** are always versioned: `products_v1`, `products_v2`, ...
- **Read alias (`products`)**: All search queries in `search-service` target `products` exclusively.
- **Write targets (configurable)**: Normally points only to the active index (`products_v1`), and temporarily expands to a list (`["products_v1", "products_v2"]`) during a zero-downtime migration.

### 2.2 Zero-Downtime Reindex Workflow (With Concurrent Live Events)

The hardest part of zero-downtime reindexing is **concurrent mutations**: while copying historical documents from `products_v1` to `products_v2`, live Kafka events continue arriving on `catalog.product.v1`. If a copy job overwrites a newer live event with an older snapshot, the new index silently regresses.

Our design prevents this race **by combining dual-writing with Elasticsearch external versioning**:

```mermaid
sequenceDiagram
    participant Kafka as Kafka (catalog.product.v1)
    participant Indexer as search-service Indexer
    participant V1 as products_v1 (live)
    participant V2 as products_v2 (new)
    participant Alias as Alias: products

    Note over V1,Alias: Steady state: Alias products -> products_v1

    Note over V2: 1. Create products_v2 with new mappings/settings
    Note over Indexer: 2. Enable dual-write targets: [products_v1, products_v2]

    par Live Events Continue Uninterrupted
        Kafka->>Indexer: ProductUpdated (id=P1, aggregateVersion=5 -> esVersion=6)
        Indexer->>V1: Index P1 (version=6, version_type=external) -> 200 OK
        Indexer->>V2: Index P1 (version=6, version_type=external) -> 201 Created
    and Historical Copy (_reindex)
        V1->>V2: POST /_reindex (version_type=external, conflicts=proceed)
        Note over V2: P1 at v4 arrives AFTER live v6 -> 409 Conflict (safely skipped!)
        Note over V2: P2 at v2 arrives with no newer doc -> 201 Created
    end

    Note over V2: 3. Restore refresh_interval, _refresh, verify counts & queries
    Alias->>Alias: 4. Atomic POST /_aliases: remove products_v1, add products_v2
    Note over Indexer,V1: 5. Soak window: keep dual-write for zero-loss rollback
    Note over Indexer,V1: 6. Stop dual-write (products_v2 only), then delete products_v1
```

### 2.3 Coordinated Dual-Writing, Refresh, Verification & Rollback

1. **Create `products_v2`** with the new mappings/settings (optionally setting `refresh_interval: "-1"` during bulk copy to maximize indexing throughput).
2. **Coordinated Dual-Write Rollout (Before `_reindex`)**:
   - Update configuration (`flashcart.search.write-indices=products_v1,products_v2`) across **all** running `search-service` instances (via rolling restart or synchronized deploy) and confirm every instance is dual-writing **before** triggering `_reindex`. Starting `_reindex` while any instance still writes only to `products_v1` could miss live updates on `products_v2`.
   - **Failure Atomicity During Dual-Write:** Every incoming Kafka event must succeed (or return confirmed `409 Conflict`) on **all** configured write targets (`products_v1` and `products_v2`) before the consumer commits the Kafka offset. If writing to `products_v2` fails transiently, the batch/record retries rather than advancing the offset and leaving a gap in `products_v2`.
3. **Run `_reindex` with External Versioning**:
   ```json
   POST /_reindex?wait_for_completion=false
   {
     "conflicts": "proceed",
     "source": { "index": "products_v1" },
     "dest":   { "index": "products_v2", "version_type": "external" }
   }
   ```
   - **Why this is race-free:**
     - If a live event writes `esVersion = 6` to `products_v2` *before* `_reindex` copies `esVersion = 4` from `products_v1`, Elasticsearch rejects the stale `4` with `409 Conflict` and `conflicts: "proceed"` skips it while preserving `6`.
     - If `_reindex` copies `esVersion = 4` *before* the live event arrives, the live event (`6 > 4`) succeeds and advances `products_v2` to `6`.
     - Because deactivated products are retained as `status: "INACTIVE"` documents (Section 4), `_reindex` copies their deactivation version too—no stale event can resurrect them.
4. **Refresh `products_v2` Explicitly**:
   - Wait for the async `_reindex` task (`GET /_tasks/{task_id}`) to complete with `failures: []` (only expected `version_conflicts` from concurrent live writes).
   - Restore `refresh_interval: "1s"` on `products_v2` and execute `POST /products_v2/_refresh` so all bulk-copied and dual-written segments are immediately visible for verification.
5. **Pre-Switch Verification Gate**:
   - Confirm Kafka consumer lag on `catalog.product.v1` is near zero.
   - Compare `products_v2` against `products_v1`: total document count, `status:ACTIVE` count, and `status:INACTIVE` count must match (within active write-rate tolerance).
   - Run smoke search, filter, sort, and facet queries directly against `products_v2` to validate the new mappings/analyzers before exposing them to storefront traffic.
6. **Atomic Alias Switch (`POST /_aliases`)**:
   ```json
   POST /_aliases
   {
     "actions": [
       { "remove": { "index": "products_v1", "alias": "products" } },
       { "add":    { "index": "products_v2", "alias": "products" } }
     ]
   }
   ```
   Elasticsearch executes all actions in `/_aliases` **atomically** in one cluster-state update. In-flight and new readers querying `products` never see 0 indices (downtime) or 2 indices (duplicate hits).
7. **Soak Window, Rollback & Decommission**:
   - **Zero-Loss Rollback Window:** Keep dual-writing to `[products_v2, products_v1]` during the initial post-switch soak window. If a relevance, latency, or mapping regression is detected, rollback is a single reverse `POST /_aliases` swap (`remove products_v2`, `add products_v1`) with **zero lost live updates**.
   - **Decommission:** Once soak metrics (`search_query_duration_seconds`, error rate, hit quality) are healthy, reconfigure `write-indices` to `[products_v2]` only, and delete `products_v1` only after the rollback window closes. (If rollback is ever needed *after* dual-writing to `products_v1` has stopped, `products_v1` must first be caught up via Kafka replay or REST backfill.)

---

## 3. Idempotent Event Processing & External Versioning (Including Version `0`)

### 3.1 Event Contract & Partitioning Guarantees

From `common` (`CatalogEventContract`, `EventEnvelope`, `ProductEventPayload`, `ProductSnapshot`):

- **Topic:** `catalog.product.v1` (3 partitions in local dev).
- **Kafka Record Key:** `aggregateId` (`product.id` UUID string), so all events for a single product land in the same partition in publish order.
- **Payload Fields:** `schemaVersion` (`1`), `aggregateId` (`UUID`), `aggregateVersion` (`long`), and full `ProductSnapshot product`.
- **Delivery Semantics:** At-least-once (from PostgreSQL outbox relay + Kafka consumer retries/rebalances). Therefore, `search-service` **must** tolerate duplicates and out-of-order deliveries (e.g., during DLT redrive, Kafka replay, or concurrent backfill).

### 3.2 Document ID & External Version Convention (Including Version `0`)

- **Document `_id`:** `product.id.toString()` (canonical UUID string). Deterministic IDs ensure one document per product regardless of how many times an event is delivered.
- **Why `esVersion = aggregateVersion + 1` Is Adopted as a Design Convention:**
  - In `catalog-service`, Hibernate `@Version` and `CatalogSeedService` start newly created products at **`aggregateVersion = 0`** (`ProductCreated` has `aggregateVersion = 0`, first `ProductUpdated` has `1`, etc.).
  - Across Elasticsearch versions and client libraries, external version `0` has historically been rejected (`illegal version value [0] for version type [EXTERNAL]`) or treated as a boundary edge case, whereas strictly positive integers (`>= 1`) are universally supported.
  - Therefore, `search-service` adopts a deterministic, strictly positive **design convention**:
    ```text
    esVersion = payload.aggregateVersion() + 1
    ```
    - `aggregateVersion = 0` (`ProductCreated`) -> `esVersion = 1`
    - `aggregateVersion = 1` (`ProductUpdated`) -> `esVersion = 2`
    - `aggregateVersion = N` -> `esVersion = N + 1`
  - **Verification Against Elasticsearch 8.17.4:** During Phase 2 implementation, the Testcontainers integration suite will explicitly verify this convention against the pinned `docker.elastic.co/elasticsearch/elasticsearch:8.17.4` image—confirming end-to-end indexing of `aggregateVersion = 0` at `esVersion = 1`, duplicate rejection at `esVersion = 1`, monotonic progression to `esVersion = 2+`, and validating ES 8.17.4's actual runtime behavior for `version = 0` with `version_type = external`.
  - **Validation Guardrail:** If `aggregateVersion < 0` or `aggregateVersion == Long.MAX_VALUE`, reject the message as malformed and route it to the Dead-Letter Topic (`catalog.product.v1.dlt`).
  - **Observability:** Store the unshifted `aggregateVersion` in `_source.version` so it matches PostgreSQL `product.version` 1:1.

### 3.3 Why `version_type=external` (Strict `>`) Over `external_gte` (`>=`)

| Scenario | Stored `_version` | Incoming `esVersion` | `version_type=external` Result | `search-service` Action |
| :--- | :--- | :--- | :--- | :--- |
| Fresh create (`v0`) | *(none)* | `1` | `201 Created` (`_version = 1`) | Commit offset, increment `outcome=indexed` |
| Normal update (`v1`) | `1` | `2` | `200 OK` (`_version = 2`) | Commit offset, increment `outcome=indexed` |
| Gap update (`v3` after `v0`) | `1` | `4` | `200 OK` (`_version = 4`) | Commit offset (state-carried snapshot is complete) |
| **Duplicate** (`v1` replayed) | `2` | `2` | **`409 Conflict`** | **Benign no-op:** log debug, increment `outcome=conflict`, commit offset |
| **Out-of-order stale** (`v0` after `v2`) | `3` | `1` | **`409 Conflict`** | **Benign drop:** log debug, increment `outcome=conflict`, commit offset |

Using strict `external` (`>`) instead of `external_gte` (`>=`) avoids rewriting an identical Lucene document and triggering unnecessary segment merges when duplicates are replayed.

---

## 4. `ProductDeactivated` Handling (Preventing Stale Resurrection)

### 4.1 Why Hard-Deleting From Elasticsearch Is Dangerous

A naive implementation would handle `ProductDeactivated` by calling `DELETE /products/_doc/{id}?version={esVersion}&version_type=external`. That creates a **silent data-corruption bug**:

1. Elasticsearch retains version tombstones for deleted documents only for `index.gc_deletes` (default **60 seconds**).
2. After 60 seconds, Lucene purges the deleted document's version metadata.
3. If a stale `ProductCreated` (`v0`) or `ProductUpdated` (`v1`) arrives later (e.g., from a Kafka replay, DLT retry, or concurrent backfill), Elasticsearch sees no existing document and **re-indexes the deactivated product as `ACTIVE`**, making a deleted product searchable again.

### 4.2 Design: Soft-Delete Projection + Mandatory Active Filter

1. **On `ProductDeactivated`:** `search-service` **indexes (upserts)** the `ProductSnapshot` with `status: "INACTIVE"` using the same `version_type=external` and `version = aggregateVersion + 1`.
   - The document remains in Elasticsearch permanently with `_version = deactivateVersion + 1`.
   - Any stale `ProductCreated` (`v0`) or `ProductUpdated` (`v1`) arriving minutes, days, or months later fails the external version check (`incoming <= stored`) with `409 Conflict` and **cannot resurrect the product**.
2. **On Every User-Facing Search Query:** `search-service` unconditionally attaches a `filter` clause:
   ```json
   "filter": [
     { "term": { "status": "ACTIVE" } }
   ]
   ```
   - `filter` context does **not** affect BM25 relevance scoring and is cached as a bitset in Elasticsearch's node query cache, making it effectively free.
3. **Future Reactivation Ready:** If `catalog-service` ever supports reactivating a product (`INACTIVE -> ACTIVE` at `v3`), `esVersion = 4 > 3` cleanly updates `status` back to `"ACTIVE"` and restores visibility.
4. **Storage Lifecycle:** Retaining `INACTIVE` documents is negligible at FlashCart's scale. If inactive products ever grow large in production, they can be pruned safely during a `products_vN -> products_vN+1` reindex once Kafka retention has passed so no stale pre-deactivation events remain in the log.

---

## 5. Initial Indexing, Kafka Replay & Backfill Strategy

### 5.1 How Seeded Products Flow Today

In `CatalogSeedService`, bulk seeding inserts `product` rows (`status = 'ACTIVE'`, `version = 0`) and `ProductCreated` rows into `outbox_event` inside the **same PostgreSQL transaction**. `catalog-service`'s outbox relay then publishes those events to `catalog.product.v1`.

### 5.2 Strategy Matrix

| Scenario | Primary Mechanism | Why & Constraints |
| :--- | :--- | :--- |
| **1. Initial bootstrap (including seeded products)** | **Kafka replay from offset `0`** (`group.id: search-service-indexer-v1`, `auto-offset-reset: earliest`) | All seeded and API-created products within Kafka retention (default 7 days) are already in `catalog.product.v1`. Zero extra code or coupling needed. |
| **2. Mapping/settings migration (`v1 -> v2`)** | **Dual-write + ES `_reindex`** (`version_type=external`, `conflicts=proceed`) | Fast, stays inside Elasticsearch, zero downtime, no load on `catalog-service` or PostgreSQL. |
| **3. Retention-expired backfill / Disaster Recovery** | **Keyset-paginated REST pull from `catalog-service`** + ES Bulk API (`version_type=external`) | When Kafka retention has expired or the ES cluster was wiped, PostgreSQL is the sole source of truth. **Strict isolation rule:** `search-service` must **never** connect to `catalog_db` directly. |

### 5.3 Backfill Details (Preserving Service Isolation)

- **Why existing `GET /products` is not enough for full backfill:** `catalog-service`'s public `GET /products` uses offset pagination (`page`/`size`, which degrades at high offsets) and returns only `ACTIVE` products.
- **Sanctioned Backfill Contract (Phase 2.x / Recovery):**
  - `catalog-service` exposes an internal read-only keyset-paginated export endpoint, e.g. `GET /internal/products/export?afterId={uuid}&limit=500&includeInactive=true` (ordered by `id ASC`, `O(1)` index seek per batch).
  - An internal/admin-only backfill runner in `search-service` (never exposed as a public product-mutation endpoint) pulls batches via REST and writes them to Elasticsearch using the **Bulk API** with `version_type=external` and `version = product.version + 1`.
  - **Concurrent Safety:** Because backfill writes use `version_type=external`, live Kafka consumption does **not** need to be paused during backfill—any product updated via Kafka during the backfill has a higher version and safely wins over the backfill snapshot.
- **Kafka Earliest-Offset & Retention Limitations (Important):**
  - `auto-offset-reset: earliest` applies **only** when a consumer group has **no committed offsets** (a brand-new `group.id` or after an explicit `kafka-consumer-groups --reset-offsets --to-earliest`). An existing consumer group resumes from its last committed offset and will not automatically re-read historical partitions.
  - Because `catalog.product.v1` uses default time/size retention (`cleanup.policy=delete`, default `retention.ms=604800000` / 7 days), any events purged by broker retention cannot be recovered via Kafka replay.
  - **Pre-Outbox Products:** Any product rows that existed in `catalog_db` *before* the transactional outbox was enabled (or were inserted out-of-band without corresponding `outbox_event` rows) never emitted an event to `catalog.product.v1`. Kafka replay cannot index pre-outbox products.
  - **Operational Takeaway:** Kafka replay is safe (idempotent under external versioning) and sufficient for fresh/seeded environments where every product passed through the outbox within retention. Whenever pre-outbox data, expired retention, or broker data loss applies, the deferred keyset REST backfill from `catalog-service` is required to achieve full parity with PostgreSQL.

---

## 6. Eventual Consistency, Failure Recovery & Observability

### 6.1 Eventual Consistency & Estimated Indexing Lag

Estimated steady-state end-to-end projection latency from `catalog-service` commit to search visibility (nominal local load, **not a hard SLA**):

1. Outbox relay poll interval: `~0–1000 ms` (`flashcart.outbox.relay.poll-interval-ms=1000`).
2. Kafka produce + consumer fetch: `~5–50 ms`.
3. Elasticsearch index + `refresh_interval`: `~0–1000 ms` (`refresh_interval: 1s`).
4. **Estimated steady-state lag:** **~1–2.5 seconds** (Near Real-Time). Under burst workloads (such as bulk seeding thousands of products, consumer group rebalances, JVM GC pauses, or Elasticsearch segment merges), lag will temporarily exceed this estimate and should be monitored via `search_indexer_event_lag_seconds` and Kafka consumer group lag.

Clients needing immediate read-after-write consistency read `GET /products/{id}` from `catalog-service` (strong consistency against PostgreSQL). Storefront search (`GET /search/products`) is explicitly eventually consistent.

### 6.2 Kafka Consumer Reliability, Offset Commit Invariant & Failure Recovery

- **Strict Offset Commit Invariant (`enable-auto-commit: false`):**
  Using record-level manual/error-handler acknowledgment (`AckMode.RECORD` or `AckMode.MANUAL_IMMEDIATE`), a Kafka offset is committed **if and only if** one of three terminal outcomes has been confirmed:
  1. **Successful Elasticsearch indexing** (`200 OK` / `201 Created`) acknowledged across **all** configured write-index targets.
  2. **Confirmed Elasticsearch version conflict** (`409 Conflict` / `version_conflict_engine_exception`), proving Elasticsearch already holds an equal or newer version of the document.
  3. **Confirmed Dead-Letter Topic publication** — `DeadLetterPublishingRecoverer` receives broker acknowledgement from `catalog.product.v1.dlt` for a non-retryable poison pill or retry-exhausted record.
  - If **none** of those three outcomes succeeds (e.g., Elasticsearch is down, a secondary dual-write index fails, or publishing to `catalog.product.v1.dlt` itself fails), the offset is **not committed** and the consumer retries/halts rather than silently dropping the event.
- **Failure Classification:**

| Failure Type | Examples | Handling Policy |
| :--- | :--- | :--- |
| **Benign Version Conflict** | ES `409 Conflict` (`version_conflict_engine_exception`) | **Do not retry, do not DLT.** Log at `DEBUG`, increment `search.indexer.events.processed{outcome="conflict"}`, commit offset. |
| **Transient Infrastructure Error** | ES connection refused, socket timeout, `429 Too Many Requests`, `503 Service Unavailable` | Spring Kafka `DefaultErrorHandler` with exponential backoff (e.g., `1s -> 2s -> 4s -> 8s`, max 5 attempts). Only if retries exhaust and DLT publication succeeds is the offset committed; if DLT publication also fails, the offset remains uncommitted. |
| **Non-Retryable / Poison Pill** | Malformed JSON, unknown `schemaVersion`, missing `aggregateId`/`product`, `aggregateVersion < 0`, ES `400 Bad Request` (`strict_dynamic_mapping_exception`) | **Zero retries** (`addNotRetryableExceptions(...)`). Immediately publish to **`catalog.product.v1.dlt`** via `DeadLetterPublishingRecoverer` preserving original headers + exception details, increment `outcome="dlt"`, and commit offset **only after** DLT broker ack so the partition is never blocked. |

### 6.3 Read-Only Surface, Currency-Aware Price Queries & Observability (`AGENTS.md` Compliance)

- **Read-Only API Contract:** `search-service` exposes **only** read endpoints (e.g., `GET /search/products` with query `q`, `categoryId`, `minPriceCents`, `maxPriceCents`, `currency`, `sort`, `page`, `size`, returning hits + category/currency/price facets). It exposes **zero** `POST`/`PUT`/`PATCH`/`DELETE` product mutation endpoints.
- **Currency-Aware Price Queries:** Because `priceCents` is stored in minor units of each product's `currency` (`USD`, `EUR`, `JPY`, etc.), comparing raw `priceCents` across mixed currencies is semantically invalid (e.g., `1000` JPY is not comparable to `1000` USD).
  - **Rule:** Whenever `minPriceCents`, `maxPriceCents`, or price sorting (`priceCents:asc` / `priceCents:desc`) is supplied, the caller **must** also supply `currency` (validated in `search-service`; omitting `currency` returns `400 Bad Request` using `com.flashcart.common.error.ApiError`).
  - Both `{ "term": { "currency": "<ISO-4217>" } }` and `{ "range": { "priceCents": { "gte": ..., "lte": ... } } }` are applied together in the `bool.filter` clause, and available currencies are surfaced via a `currency` `terms` facet.
- **Actuator & Micrometer Metrics:**
  - `GET /actuator/health` — includes Elasticsearch client health check and disk/cluster status.
  - `GET /actuator/prometheus` — exposes:
    - `search_indexer_events_processed_total{eventType, outcome}` (`indexed`, `conflict`, `dlt`)
    - `search_indexer_es_duration_seconds` (timer for ES index/bulk requests)
    - `search_indexer_event_lag_seconds` (distribution of `now - envelope.occurredAt`)
    - `search_query_duration_seconds` (timer for storefront search queries)
- **Drift Detection:** Compare `catalog-service` active product count against Elasticsearch `products` alias `status:ACTIVE` count periodically; if drift exceeds threshold after lag settles, trigger keyset REST backfill.

---

## 7. Proposed Integration Test Suite (Testcontainers)

All integration tests will run against **real `arm64`-compatible containers** via Testcontainers (`apache/kafka:3.9.2` and `docker.elastic.co/elasticsearch/elasticsearch:8.17.4` with `xpack.security.enabled=false`)—no mocks for Elasticsearch or Kafka.

| # | Test Case | What It Proves |
| :--- | :--- | :--- |
| 1 | `bootstrapCreatesVersionedIndexAndAliasIdempotently` | Startup creates `products_v1` with `dynamic: strict`, custom analyzer/normalizer, and binds alias `products -> products_v1`; re-running bootstrap on restart is a safe no-op. |
| 2 | `fullProductLifecycleCreatedUpdatedDeactivated` | Verifies the `aggregateVersion + 1` convention against ES 8.17.4 (`ProductCreated` `v0` -> `esVersion=1`, `ProductUpdated` `v1` -> `esVersion=2`, `ProductDeactivated` `v2` -> `esVersion=3` with `status=INACTIVE` hidden from user search), and verifies ES 8.17.4 runtime behavior for external version `0` vs. `>= 1`. |
| 3 | `duplicateEventIsIdempotentNoOp` | Re-publishing an identical `ProductCreated` (`v0`) or `ProductUpdated` (`v1`) triggers ES `409 Conflict`, is swallowed cleanly without DLT or error, commits offset, and increments the `conflict` metric. |
| 4 | `outOfOrderStaleEventDoesNotOverwriteNewerVersion` | Publishing `ProductUpdated` (`v2`) before `ProductUpdated` (`v1`) and `ProductCreated` (`v0`) preserves `v2` state in Elasticsearch. |
| 5 | `deactivatedProductCannotBeResurrectedByStaleEvent` | Publishing `ProductDeactivated` (`v2`) followed by stale `ProductCreated` (`v0`) or `ProductUpdated` (`v1`) keeps `status=INACTIVE` and excludes the product from search results. |
| 6 | `searchSupportsFullTextStemmingFiltersFacetsAndSorting` | Verifies stemmed/case-insensitive `name`/`description` matching, exact case-insensitive `sku` match, `categoryId`/`currency`/`priceCents` range filtering (including `400 Bad Request` when `minPriceCents`/`maxPriceCents` is passed without `currency`), category/currency facet counts, and sorting (`priceCents:asc/desc`, `createdAt:desc`, relevance). |
| 7 | `poisonPillRoutesToDeadLetterTopicWithoutBlockingPartition` | Publishing malformed JSON and negative `aggregateVersion` routes them to `catalog.product.v1.dlt` while a subsequent valid event on the same partition is indexed normally. |
| 8 | `zeroDowntimeReindexAndAtomicAliasSwitchWithConcurrentWrite` | Creates `products_v2`, writes a newer live event (`v5`) to `products_v2`, runs `_reindex` (`version_type=external`, `conflicts=proceed`) from `products_v1` containing stale `v3`, swaps alias `products` atomically, and verifies `v5` is preserved and readable via `products`. |
| 9 | `actuatorHealthAndPrometheusMetricsExposed` | Verifies `GET /actuator/health` reports `UP` (including Elasticsearch) and `GET /actuator/prometheus` exposes `search_indexer_events_processed_total` and `search_query_duration_seconds`. |

---

## 8. Approved Decisions (Locked for Prompt 2.2)

1. **Elasticsearch Java Client:** Approved — use the official **`co.elastic.clients:elasticsearch-java`** client directly for explicit, transparent control over `version_type=external`, custom `bool`/`filter` queries, aggregations, and alias operations.
2. **Backfill Implementation Timing:** Approved — use Kafka replay (`auto-offset-reset: earliest`) for initial Phase 2 indexing (covering seeded and live outbox events within retention), and defer the `catalog-service` keyset export endpoint + `search-service` backfill runner to a dedicated follow-up task.
