# Phase 2 — Zero-Downtime Admin Reindex & Catalog Backfill (`p2-reindex`)

> **Status:** Completed — affected-module verification (`./mvnw -pl catalog-service,search-service -am verify`) and live 10,001-product acceptance check complete.  
> **Depends On:** [p2-search-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p2-search-design.md), [p2-search-consumer.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p2-search-consumer.md), and [p2-search-api.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p2-search-api.md) (all Completed).  
> **Scope:** Admin reindex orchestration (`POST /admin/reindex`, `GET /admin/reindex/{jobId}`, `GET /admin/reindex/latest`) in `search-service`, internal keyset-paginated product export API (`GET /internal/products/export`, `GET /internal/products/export/counts`) in `catalog-service`, live Kafka dual-write coordination, atomic alias switching, rollback documentation, unit + Testcontainers tests, and live local verification of all `10,001` catalog products.

---

## Why This Architecture

Event-driven search projections eventually need a **full rebuild from the source of truth**—whether to recover pre-outbox historical rows (like the `1` `INACTIVE` pre-outbox product in local `catalog_db`), recover from expired Kafka retention, or apply breaking Elasticsearch mapping/analyzer changes.

Doing a rebuild safely with **zero search downtime** and **strict service isolation** requires four coordinated mechanisms:

1. **Sanctioned Keyset Export (No Cross-Service DB Access):** `search-service` pulls products from `catalog-service` over HTTP using keyset pagination (`WHERE id > :afterId ORDER BY id ASC LIMIT :limit`). Unlike `OFFSET`, keyset pagination uses PostgreSQL's primary key B-tree index in `O(1)` per page and includes **both `ACTIVE` and `INACTIVE`** rows along with their optimistic-lock `version`.
2. **Versioned Index + Live Kafka Dual-Write:** Before backfill starts, `search-service` creates the next versioned index (`products_v{N+1}`) with the approved strict mappings and enables live dual-writing (`[sourceIndex, targetIndex]`) so concurrent creates, updates, and deactivations from Kafka hit both indices with `version_type=external` (`esVersion = aggregateVersion + 1`).
3. **External-Versioned Bulk Backfill:** Backfill writes to `products_v{N+1}` via Elasticsearch `_bulk` using `version_type=external`. If a live Kafka event already wrote a newer version (`v5`) before the backfill snapshot (`v4`) arrives, Elasticsearch returns `409 Conflict` for that item—treated as a benign conflict rather than an error, so newer live writes are never overwritten.
4. **Refresh, Verification & Atomic Alias Switch:** After restoring `refresh_interval: "1s"`, explicitly refreshing `products_v{N+1}`, and verifying document counts against `catalog-service`, `search-service` executes a single atomic `POST /_aliases` swap (`remove sourceIndex`, `add targetIndex` with `is_write_index: true`). `GET /search` traffic through the `products` alias experiences **zero failed requests**, and the previous index (`products_v{N}`) is preserved untouched for rollback.

---

## 1. End-to-End Reindex Flow

```mermaid
sequenceDiagram
    participant Admin
    participant SearchAPI as search-service (/admin/reindex)
    participant Registry as WriteTargetRegistry (Kafka Indexer)
    participant Catalog as catalog-service (/internal/products/export)
    participant V1 as products_v1 (live)
    participant V2 as products_v2 (new)
    participant Alias as Alias: products

    Admin->>SearchAPI: POST /admin/reindex (X-Admin-Token)
    SearchAPI->>V2: 1. Create next versioned index (products_v2, refresh_interval=-1)
    SearchAPI->>Registry: 2. Enable dual-write: [products_v1, products_v2]
    SearchAPI-->>Admin: 202 Accepted (jobId, RUNNING, Location: /admin/reindex/{jobId})

    par Live Kafka Events Continue Uninterrupted
        Registry->>V1: Index event (version_type=external)
        Registry->>V2: Index event (version_type=external)
    and Keyset Backfill Loop
        loop until hasMore == false
            SearchAPI->>Catalog: GET /internal/products/export?afterId=...&limit=500 (X-Internal-Token)
            Catalog-->>SearchAPI: Page of ACTIVE + INACTIVE products with versions
            SearchAPI->>V2: _bulk index (version=product.version+1, version_type=external)
            Note over V2: 409 Conflict from newer live event -> benign conflict count
        end
    end

    SearchAPI->>V2: 3. Restore refresh_interval=1s + POST /products_v2/_refresh
    SearchAPI->>Catalog: 4. GET /internal/products/export/counts
    SearchAPI->>V2: 5. Verify total/ACTIVE/INACTIVE counts >= catalog counts (0 bulk failures)
    SearchAPI->>Alias: 6. Atomic POST /_aliases (remove products_v1, add products_v2 is_write_index=true)
    SearchAPI->>Registry: 7. Switch write target exclusively to [products_v2] (preserve products_v1)
    Note over SearchAPI: Job status -> COMPLETED
```

---

## 2. Detailed Design

### 2.1 `catalog-service`: Internal Keyset Export API

- **Access Control:** Protected by a dedicated shared-secret header `X-Internal-Token` validated with constant-time comparison (`MessageDigest.isEqual`) against `flashcart.internal.token` (env `CATALOG_INTERNAL_TOKEN`, dev default configured in `application.yml`). Missing or invalid token returns `401 Unauthorized` (`UNAUTHORIZED`) via RFC 7807 `ProblemDetail`.
- **Endpoints (`InternalProductExportController`):**
  1. `GET /internal/products/export?afterId={uuid}&limit={n}`
     - `afterId` optional `UUID` (omit on first batch; pass `nextAfterId` on subsequent batches).
     - `limit` optional `int` (default `500`, validated `1..1000`).
     - Queries PostgreSQL via `ProductRepository`:
       - `afterId == null`: `findAllByOrderByIdAsc(PageRequest.of(0, limit))`
       - `afterId != null`: `findByIdGreaterThanOrderByIdAsc(afterId, PageRequest.of(0, limit))`
     - Returns `ProductExportBatch` record:
       - `List<ProductExportItem> items` (`id`, `sku`, `name`, `description`, `priceCents`, `currency`, `categoryId`, `status`, `version`, `createdAt`, `updatedAt` — **both `ACTIVE` and `INACTIVE`**)
       - `UUID nextAfterId` (last item's `id`, or `null` when empty)
       - `boolean hasMore` (`items.size() == limit`)
  2. `GET /internal/products/export/counts`
     - Returns `ProductExportCounts` record: `long total`, `long active`, `long inactive`.

### 2.2 `search-service`: Admin Reindex Endpoints & Concurrency Protection

- **Access Control:** Protected by `X-Admin-Token` header validated via constant-time comparison against `flashcart.search.admin.token` (env `SEARCH_ADMIN_TOKEN`, dev default configured in `application.yml`). Missing/invalid token returns `401 Unauthorized` (`UNAUTHORIZED`).
- **Endpoints (`AdminReindexController`):**
  - `POST /admin/reindex` (optional `Idempotency-Key` header):
    - If an `Idempotency-Key` matches a previous job created with that key, returns the existing job (`202 Accepted` if still running, `200 OK` if completed/failed) without launching a duplicate job.
    - **Concurrent-job protection:** Uses an `AtomicReference<UUID> activeJobId`. If another reindex job is currently `PENDING`/`RUNNING`, rejects with **`409 Conflict`** (`REINDEX_ALREADY_RUNNING`) including the active `jobId`.
    - Launches execution asynchronously on a dedicated single-thread `ExecutorService` (`reindex-worker`) and returns **`202 Accepted`** with `Location: /admin/reindex/{jobId}` and the initial `ReindexJobStatus`.
  - `GET /admin/reindex/{jobId}` — returns current `ReindexJobStatus` (`404 Not Found` if unknown).
  - `GET /admin/reindex/latest` — returns the most recent `ReindexJobStatus` (`404 Not Found` if none).
- **`ReindexJobStatus` (Java `record`):**
  - `UUID jobId`, `ReindexState state` (`PENDING`, `RUNNING`, `COMPLETED`, `FAILED`), `String phase`, `String sourceIndex`, `String targetIndex`, `long exportedCount`, `long indexedCount`, `long conflictCount`, `long catalogTotal`, `long targetTotal`, `long targetActive`, `long targetInactive`, `String errorMessage`, `Instant startedAt`, `Instant completedAt`.

### 2.3 Next Versioned Index Selection & Dual-Write Coordination

- **Next Version Calculation (`resolveNextVersionedIndex`):**
  - Queries Elasticsearch for existing indices matching `{alias}_v*` (e.g., `products_v1`, `products_v2`) and parses integer suffixes.
  - Selects `products_v{maxVersion + 1}` (e.g., `products_v2` after `products_v1`, or `products_v3` after a failed/partial `products_v2`). Never reuses or overwrites an existing index.
- **Dynamic Dual-Write Coordination (`ElasticsearchIndexBootstrapper`):**
  - Adds thread-safe methods:
    - `enableDualWrite(String sourceIndex, String targetIndex)` -> sets `activeWriteIndices = List.of(sourceIndex, targetIndex)`.
    - `completeSwitchTo(String newPrimaryIndex)` -> sets `activeWriteIndices = List.of(newPrimaryIndex)`.
    - `revertWriteTargetTo(String sourceIndex)` -> sets `activeWriteIndices = List.of(sourceIndex)` on failure.
  - Live Kafka events continue flowing through `ElasticsearchProductIndexWriter`, which synchronously writes every event to all indices in `resolveWriteIndices()` using `version_type=external` (`aggregateVersion + 1`).
  - *Multi-Instance Note:* In this single-instance local setup, dual-write targets are coordinated in-process via `ElasticsearchIndexBootstrapper`. In a multi-instance production cluster, dual-write activation would be coordinated across all instances (via config rollout or shared cluster metadata) before starting the backfill loop.

### 2.4 Bulk Backfill, Verification, Atomic Switch & Failure/Restart Safety

- **Bulk Indexing:** Uses `ElasticsearchClient.bulk(...)` with `VersionType.External` and `version = item.version() + 1L` for each batch of up to `500` products.
  - Item `status == 200 || status == 201` -> increment `indexedCount`.
  - Item `status == 409` (`version_conflict_engine_exception`) -> increment `conflictCount` (benign: live Kafka event wrote an equal or newer version first).
  - Any other item error or transport failure -> abort job immediately and trigger safe failure cleanup.
- **Refresh & Verification:**
  1. Restore `refresh_interval` on `targetIndex` to configured default (`1s`) and call `POST /{targetIndex}/_refresh`.
  2. Query `catalog-service` `GET /internal/products/export/counts` (`catalogTotal`, `catalogActive`, `catalogInactive`).
  3. Query `targetIndex` total, `ACTIVE`, and `INACTIVE` counts (`track_total_hits: true`).
  4. Verify `targetTotal >= catalogTotal` and `targetTotal >= exportedCount` (allowing `>=` only if concurrent creates arrived after export started; failing if any documents are missing).
- **Atomic Alias Switch:**
  - Single `elasticsearchClient.indices().updateAliases(...)` request removing `products` from all current alias targets (`sourceIndex`) and adding `products` -> `targetIndex` with `isWriteIndex(true)`.
  - `sourceIndex` (`products_v1`) is **never deleted** by the job.
- **Failure & Restart Safety:**
  - On any failure before the alias switch: `finally`/catch reverts dual-write back to `[sourceIndex]`, leaves alias `products -> sourceIndex` untouched, marks job `FAILED`, and releases `activeJobId`.
  - On `search-service` restart mid-reindex: alias `products` still points to `sourceIndex`, `ElasticsearchIndexBootstrapper` resolves `[sourceIndex]` from the existing alias on startup, and live Kafka indexing resumes normally. The abandoned `targetIndex` is ignored; the next `POST /admin/reindex` allocates `products_v{N+2}`.
- **Rollback Runbook (documented in `docs/search-queries.md` or `docs/plans/p2-reindex.md`):**
  ```bash
  curl -X POST "http://127.0.0.1:9200/_aliases" -H "Content-Type: application/json" -d '{
    "actions": [
      { "remove": { "index": "products_v2", "alias": "products" } },
      { "add":    { "index": "products_v1", "alias": "products", "is_write_index": true } }
    ]
  }'
  ```
  *(Note: if live mutations arrived after switching writes exclusively to `products_v2`, replay `catalog.product.v1` or re-run backfill to bring `products_v1` up to date after rolling back.)*

### 2.5 Observability (`AGENTS.md` Compliance)

- Low-cardinality Micrometer metrics in `SearchReindexMetrics`:
  - `search.reindex.jobs.total` (Counter, tag: `outcome` = `completed` | `failed` | `rejected`)
  - `search.reindex.duration` (Timer, tag: `outcome` = `completed` | `failed`)
  - `search.reindex.documents.total` (Counter, tag: `outcome` = `indexed` | `conflict`)

---

## 3. File List

### `catalog-service` Changes (5 files)
1. `catalog-service/src/main/resources/application.yml` — add `flashcart.internal.token` (`CATALOG_INTERNAL_TOKEN`).
2. `catalog-service/src/main/java/com/flashcart/catalog/repository/ProductRepository.java` — add keyset pagination queries (`findAllByOrderByIdAsc`, `findByIdGreaterThanOrderByIdAsc`) and `countByStatus`.
3. `catalog-service/src/main/java/com/flashcart/catalog/api/dto/ProductExportItem.java`, `ProductExportBatch.java`, `ProductExportCounts.java` — Java `record` DTOs for internal export.
4. `catalog-service/src/main/java/com/flashcart/catalog/api/controller/InternalProductExportController.java` — token-restricted `GET /internal/products/export` and `GET /internal/products/export/counts`.
5. `catalog-service/src/test/java/com/flashcart/catalog/CatalogProductExportIntegrationTest.java` — PostgreSQL Testcontainers integration test verifying keyset pagination, inclusion of `ACTIVE` + `INACTIVE` products and `version`, counts endpoint, and `401` token enforcement.

### `search-service` Changes (14 files)
6. `search-service/src/main/java/com/flashcart/search/config/SearchProperties.java` — add `Admin` (`token`), `Catalog` (`baseUrl`, `internalToken`, `connectTimeoutMs`, `readTimeoutMs`), and `Reindex` (`batchSize=500`, `disableRefreshDuringBackfill=true`) records.
7. `search-service/src/main/resources/application.yml` — add `flashcart.search.admin.*`, `flashcart.search.catalog.*`, and `flashcart.search.reindex.*` defaults.
8. `search-service/src/main/java/com/flashcart/search/index/ElasticsearchIndexBootstrapper.java` — expose `createVersionedIndex(indexName, refreshInterval)`, `resolveCurrentAliasTargets()`, `resolveNextVersionedIndex()`, `enableDualWrite(...)`, `completeSwitchTo(...)`, `revertWriteTargetTo(...)`.
9. `search-service/src/main/java/com/flashcart/search/reindex/CatalogExportClient.java` + `RestCatalogExportClient.java` — Spring `RestClient` HTTP client calling `catalog-service` `/internal/products/export` and `/internal/products/export/counts` with `X-Internal-Token`.
10. `search-service/src/main/java/com/flashcart/search/reindex/ReindexState.java` + `ReindexJobStatus.java` — job state enum and status `record`.
11. `search-service/src/main/java/com/flashcart/search/reindex/ReindexService.java` — async job orchestration, concurrent-job lock (`409`), `Idempotency-Key` dedup, next versioned index creation, dual-write coordination, external-versioned `_bulk` backfill, refresh + verification, atomic `/_aliases` swap, safe failure cleanup, metrics.
12. `search-service/src/main/java/com/flashcart/search/api/controller/AdminReindexController.java` — `X-Admin-Token`-protected `POST /admin/reindex`, `GET /admin/reindex/{jobId}`, `GET /admin/reindex/latest`.
13. `search-service/src/main/java/com/flashcart/search/metrics/SearchReindexMetrics.java` — low-cardinality Prometheus metrics for reindex jobs.
14. `search-service/src/test/java/com/flashcart/search/reindex/ReindexServiceTest.java` — unit tests for token validation, concurrent-job `409 Conflict`, `Idempotency-Key` replay, next versioned index naming, and dual-write revert on failure.
15. `search-service/src/test/java/com/flashcart/search/ReindexIntegrationTest.java` — Kafka + Elasticsearch `8.17.4` Testcontainers integration test (reusing `SearchTestContainers`) covering:
    - Backfill of pre-outbox products (including `INACTIVE` products never sent to Kafka)
    - Concurrent creates, updates, and deactivations arriving via Kafka during reindex (dual-write + external versioning)
    - Stale events rejected (`409` conflict; newer version preserved)
    - Repeated reindexing (`products_v1 -> products_v2 -> products_v3`) preserving previous indices
    - Failure recovery (export failure keeps alias on `products_v1`, reverts dual-write, next reindex succeeds on next version)
    - Continuous concurrent `GET /search` traffic across the entire reindex and alias switch asserting **0 failed search requests**!

---

## 4. Verification Plan (Progressive Testing Policy)

1. **During implementation:**
   - Focused `catalog-service` export test: `./mvnw -pl catalog-service -am test -Dtest=CatalogProductExportIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`
   - Focused `search-service` reindex tests: `./mvnw -pl search-service -am test -Dtest=ReindexServiceTest,ReindexIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`
2. **At checkpoint completion:**
   - Affected-module verification: `./mvnw -pl catalog-service,search-service -am verify`
3. **Live Local Acceptance Check (Docker Compose):**
   - Start `catalog-service` and `search-service`, trigger `POST /admin/reindex` with `X-Admin-Token` while running continuous `GET /search` requests in parallel.
   - Verify all **`10,001`** catalog products (`10,000 ACTIVE` + `1 INACTIVE` pre-outbox `SMOKE-1796921277`) are indexed in `products_v2`, alias `products` points atomically to `products_v2`, `products_v1` is preserved, and **0 search requests failed**.

---

## 5. Actual Results, Acceptance Summary & Known Limitations (Phase 2 Closure)

### 5.1 Live 10,001-Product Acceptance Results (Local Docker Compose)

- **Migration:** `products_v1 -> products_v2` completed in **`7.60 seconds`** (`HTTP 202 Accepted`, `jobId=7c133d08-8b7a-4736-8dd0-8d8fdda8a360`).
- **Backfill & Reconciliation:** `10,001` exported, `10,001` indexed, `0` conflicts, **`10,001 / 10,001`** reconciled by ID, monotonic version, and status via batched `_mget`.
- **Target Index Parity (`products_v2`):** `10,001` total (`10,000 ACTIVE`, `1 INACTIVE`). Historical pre-outbox product `d1ce0ee7-855d-4e8d-b90a-d832e8ff1f41` (`SMOKE-1796921277`, `version=2`, `status=INACTIVE`) is indexed at `_version=3` and excluded from `GET /search?q=SMOKE-1796921277` (`totalElements=0`).
- **Alias & Rollback Preservation:** `products` alias switched atomically to `products_v2` (`is_write_index: true`); `products_v1` preserved untouched (`10,000` docs).
- **Zero-Downtime Concurrent Search Load (4 concurrent threads):**
  - Total `GET /search?q=Headphones&size=10` requests: **`298`**
  - Failed requests: **`0`** (`0.00%` error rate)
  - Latency: `avg = 115.93 ms`, `p50 = 104.54 ms`, `p95 = 168.58 ms`, `max = 415.29 ms`

### 5.2 Hardened Reliability Invariants

- **Atomic Lock Ownership:** `.flashcart_reindex_jobs/active-lock` is acquired with `OpType.Create` and released with Elasticsearch optimistic concurrency control (`ifSeqNo` + `ifPrimaryTerm`) after verifying both `jobId` and `instanceId`, preventing one owner from ever deleting another owner's lock.
- **Terminal-State Ordering:** Lock release executes *before* persisting terminal `COMPLETED`/`FAILED` job status so polling callers that immediately trigger a follow-up `POST /admin/reindex` never race into a spurious `409 Conflict`.
- **Crash Recovery Before vs. After Alias Switch:** On startup, `ReindexJobStore.recoverOrphanedJobOnStartup` inspects the live `products` alias targets before finalizing an orphaned `RUNNING` job:
  - If the alias had **already switched** to `lock.targetIndex`, the job recovers as `COMPLETED` (`phase = RECOVERED_AFTER_ALIAS_SWITCH`).
  - If the alias still points to `lock.sourceIndex`, the job recovers as `FAILED` (`phase = INTERRUPTED_BY_RESTART`) and the active alias remains untouched.
- **Fail-Closed Authentication:** `CATALOG_INTERNAL_TOKEN` and `SEARCH_ADMIN_TOKEN` default to empty strings; endpoints reject all calls with `401 Unauthorized` unless explicitly configured via environment variables.

### 5.3 Deployment & Known Limitations

- **Single-Instance Reindex Restriction (Enforced):** `ReindexService` explicitly requires `flashcart.search.reindex.single-instance-enforced=true` (rejecting with `409 SINGLE_INSTANCE_REQUIRED` otherwise) because dual-write targets are coordinated in-process via `ElasticsearchIndexBootstrapper`'s `ReentrantReadWriteLock`. Running multiple `search-service` replicas in production requires externally coordinated dual-write rollout across all replicas before running backfill.
- **Rollback Synchronization:** Rolling back via an atomic reverse `POST /_aliases` (`remove products_v2`, `add products_v1` with `is_write_index: true`) immediately restores `products_v1`, but any mutations published to Kafka after dual-writing to `products_v1` stopped must be replayed from `catalog.product.v1` or backfilled to synchronize `products_v1`.
- **Pagination Depth:** `GET /search` caps `size <= 100` and `(page + 1) * size <= 10,000`; deep pagination beyond 10,000 results would require `search_after` + Point-in-Time (PIT).
