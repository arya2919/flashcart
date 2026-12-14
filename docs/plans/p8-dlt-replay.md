# Phase 8 — Protected DLT Replay Endpoint & Operator CLI (`p8-dlt-replay`)

> **Status:** Completed — protected DLT replay endpoint, Flyway audit schema (`V3__init_dlt_replay_audit.sql`), `tools/dlt-replay.sh` CLI, and unit/integration tests verified.  
> **Depends On:** Completed [p8-messaging-starter.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p8-messaging-starter.md).  
> **Goal:** Implement a fail-closed, auditable, bounded DLT replay endpoint in `order-service` (`POST /admin/dlt/replay`, `GET /admin/dlt/replays`, `GET /admin/dlt/replays/{jobId}`) plus an operator CLI script in `tools/dlt-replay.sh`, preserving original message identity/correlation headers, confirming broker acknowledgements, and guaranteeing zero DLT deletion or business consumer offset resets.

---

## 1. Security, Safety & Governance Design

### 1.1 Fail-Closed Admin Authentication
- Configured via `ORDER_ADMIN_TOKEN` (`flashcart.order.admin.token`, default empty).
- **Fail-closed contract:**
  - If `flashcart.order.admin.token` is null or blank -> **`503 Service Unavailable`** (`ADMIN_AUTH_UNCONFIGURED`).
  - If `X-Admin-Token` header is missing or fails constant-time `MessageDigest.isEqual` -> **`401 Unauthorized`** (`UNAUTHORIZED`).
- Optional `X-Admin-Actor` header (defaults to `"admin"`, trimmed & capped at 100 chars) recorded on every dry-run and execution audit row.

### 1.2 Allowlisted DLT -> Target Topic Mapping
Only explicitly allowlisted DLT topics can be read or replayed (any other topic returns `400 Bad Request` / `TOPIC_NOT_ALLOWLISTED`):

| Allowlisted DLT Topic | Resolved Target Topic |
| :--- | :--- |
| `inventory.commands.v1.DLT` | `inventory.commands.v1` |
| `payment.commands.v1.DLT` | `payment.commands.v1` |
| `order.saga.replies.v1.DLT` | Resolved per-record from `dlt-original-topic` / `kafka_dlt-original-topic` header; must be allowlisted (`inventory.events.v1` or `payment.events.v1`), else `SKIPPED_MALFORMED` |
| `catalog.product.v1.dlt` | `catalog.product.v1` |

### 1.3 Non-Destructive Stateless DLT Reading
- Uses a short-lived, **group-less** `KafkaConsumer` with manual `assign(partitions)` + `seek(tp, startOffset)` bounded by `endOffsets(partitions)`.
- **Never joins a consumer group**, **never commits offsets**, **never resets any business consumer group offset**, and **never deletes DLT records**.

### 1.4 Header Hygiene & Bounded Replay Metadata
- **Preserved:** original `key`, `value` (payload), `messageId` / `eventId`, `eventType`, `aggregateId`, `schemaVersion`, `source`, `correlationId`, `causationId`.
- **Stripped before re-publishing (prevents unbounded header accumulation):** `dlt-original-*`, `dlt-exception-*`, `dlt-failed-at`, `kafka_dlt-*`, and prior `replay-*` headers.
- **Single-valued replay metadata added:** `replay-job-id`, `replay-count` (incremented integer), `replay-at` (UTC ISO-8601), `replay-actor`, `replay-source-dlt`.
- **Infinite-loop guard:** Records with `priorReplayCount >= maxReplayCount` (default `5`, configurable) are skipped as `SKIPPED_MAX_REPLAYS`.

### 1.5 Bounded Selection, Rate Limiting, Concurrent-Job Protection & Confirmed Broker Ack
- **Selection bounds:** `partition` (optional), `fromOffset` (optional inclusive `>= 0`), `toOffset` (optional inclusive `>= fromOffset`), `maxRecords` (default `50`, hard cap configurable `maxBatchSize = 500`), `dryRun` (default `true`).
- **Rate limit:** Configurable `rateLimitPerSecond` (default `50`, hard cap `200`), enforced via inter-send pacing.
- **Concurrent-job protection (multi-instance safe):** PostgreSQL partial unique index `uq_dlt_replay_active_topic ON dlt_replay_audit (dlt_topic) WHERE status = 'RUNNING'` rejects overlapping non-dry-run replays on the same DLT with **`409 Conflict`** (`REPLAY_ALREADY_RUNNING`).
- **Confirmed broker acknowledgement:** Every replayed record waits synchronously on `kafkaTemplate.send(record).get(sendTimeoutMs, TimeUnit.MILLISECONDS)` before marking the audit item `PUBLISHED`. If a publish fails mid-batch, that item is recorded `FAILED`, remaining items continue or stop cleanly, and the job completes as `PARTIAL_FAILURE` (or `FAILED`) while releasing the `RUNNING` lock.
- **Repeated replay & stale Saga safety:** Because original `messageId` (`eventId`) and payload are preserved verbatim, `saga_inbox` (`order-service`), `processed_message` (`inventory-service`), `payment_command_inbox` + `charge:{orderId}` (`payment-service`), and ES external versioning (`search-service`) guarantee **exactly-once business effects**.

---

## 2. Database Schema & API Contract

### 2.1 Flyway Migration (`order-service/src/main/resources/db/migration/V3__init_dlt_replay_audit.sql`)
- `dlt_replay_audit`: `id UUID PK`, `dlt_topic`, `actor`, `reason`, `dry_run`, `status` (`RUNNING`, `DRY_RUN`, `COMPLETED`, `PARTIAL_FAILURE`, `FAILED`), `partition_filter`, `from_offset`, `to_offset`, `max_records`, `rate_limit_per_second`, `selected_count`, `replayed_count`, `skipped_count`, `failed_count`, `started_at`, `completed_at`, `error_message`.
- Partial unique index: `CREATE UNIQUE INDEX uq_dlt_replay_active_topic ON dlt_replay_audit (dlt_topic) WHERE status = 'RUNNING';`
- `dlt_replay_audit_item`: `id UUID PK`, `job_id UUID NOT NULL REFERENCES dlt_replay_audit(id)`, `dlt_topic`, `dlt_partition`, `dlt_offset`, `target_topic`, `record_key`, `message_id`, `replay_count`, `outcome` (`PREVIEWED`, `PUBLISHED`, `SKIPPED_MALFORMED`, `SKIPPED_MAX_REPLAYS`, `FAILED`), `detail`, `processed_at`.

### 2.2 REST Endpoints (`order-service`)
- `POST /admin/dlt/replay` — runs dry-run preview (`dryRun=true`, default) or executes bounded replay (`dryRun=false`); returns `200 OK` with `DltReplayResponse` (job summary + per-item preview/outcomes).
- `GET /admin/dlt/replays?limit=20` — lists recent replay audit jobs (newest first, capped at `100`).
- `GET /admin/dlt/replays/{jobId}` — fetches a specific replay audit job and its per-record item outcomes.

### 2.3 Metrics (`DltReplayMetrics`)
- `order_dlt_replay_jobs_total{dltTopic, dryRun, outcome}`
- `order_dlt_replay_records_total{dltTopic, outcome}`
- `order_dlt_replay_duration_seconds{dltTopic}`

### 2.4 Operator CLI (`tools/dlt-replay.sh`)
- Bash CLI wrapping `curl` against `${ORDER_SERVICE_URL:-http://127.0.0.1:8085}`, requiring `ORDER_ADMIN_TOKEN` from environment (fail-fast if unset).
- Defaults to **dry-run** (`dryRun=true`); requires explicit `--execute` flag to publish.
- Supports `--dlt-topic`, `--partition`, `--from-offset`, `--to-offset`, `--max-records`, `--rate-limit`, `--actor`, `--reason`, `--list`, and `--job-id`.

---

## 3. File List

### New Files (11)
1. `order-service/src/main/resources/db/migration/V3__init_dlt_replay_audit.sql`
2. `order-service/src/main/java/com/flashcart/order/dlt/DltReplayProperties.java`
3. `order-service/src/main/java/com/flashcart/order/dlt/DltReplayDtos.java` (Java `record`s for request, job response, item response)
4. `order-service/src/main/java/com/flashcart/order/dlt/DltReplayMetrics.java`
5. `order-service/src/main/java/com/flashcart/order/dlt/DltReplayAuditRepository.java` (JDBC repository for `dlt_replay_audit` & `dlt_replay_audit_item`)
6. `order-service/src/main/java/com/flashcart/order/dlt/DltRecordReader.java` (stateless group-less `KafkaConsumer` reader)
7. `order-service/src/main/java/com/flashcart/order/dlt/DltReplayService.java` (allowlist, header hygiene, rate limiting, sync ack, concurrent lock, audit persistence)
8. `order-service/src/main/java/com/flashcart/order/api/controller/AdminDltReplayController.java` (fail-closed `X-Admin-Token` check + endpoints)
9. `tools/dlt-replay.sh` (executable CLI script)
10. `order-service/src/test/java/com/flashcart/order/dlt/DltReplayServiceUnitTest.java` (header hygiene, partial publish failure, concurrent lock conflict, max replay count, malformed skipping)
11. `order-service/src/test/java/com/flashcart/order/DltReplayIntegrationTest.java` (PostgreSQL + Kafka Testcontainers: fail-closed auth, allowlist, dry-run preview, poison recovery, duplicate replay + stale Saga exactly-once effects, DLT record preservation & untouched business offsets)

### Modified Files (3)
12. `order-service/src/main/resources/application.yml` (add `flashcart.order.admin.token` and `flashcart.order.dlt-replay.*` defaults)
13. `docs/metrics.md` (add `order_dlt_replay_*` metrics)
14. `docs/plans/p8-dlt-replay.md` (mark `Completed` upon verification)

---

## 4. Verification Plan (Progressive Testing Policy)
1. Focused unit & integration tests: `./mvnw -pl order-service -am test -Dtest=DltReplayServiceUnitTest,DltReplayIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`
2. CLI syntax & dry-run check: `bash -n tools/dlt-replay.sh`
3. Checkpoint module verification: `./mvnw -pl order-service -am verify`
