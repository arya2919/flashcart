# Phase 11.1 — Prometheus & Grafana Observability Stack (`observability` Compose Profile)

**Status:** Completed (Verified live with 8/8 Prometheus targets UP, 5 auto-provisioned Grafana dashboards, and bounded HTTP SLO histograms)  
**Scope:** `infra/docker-compose.yml`, `infra/prometheus/`, `infra/grafana/`, `Makefile`, `.env.example`, and Actuator metrics configuration across all 7 services (`8080–8086`)

---

## 1. Why Observability Before Load Testing & Kubernetes?

Metrics already exist across every FlashCart service (`docs/metrics.md` Sections 1–10), but raw `/actuator/prometheus` text endpoints cannot answer time-series questions like *"What was our p99 checkout latency during the burst?"* or *"Did the cart cache hit ratio drop while the circuit breaker opened?"* Adding Prometheus scraping and auto-provisioned Grafana dashboards under the `observability` Compose profile turns those counters, gauges, and timers into live, persistent visibility without adding overhead when observability is turned off.

---

## 2. Audit of Existing Instrumentation vs. Gaps

| Area | Current State (Audited) | Gap to Close in Prompt 11.1 |
| :--- | :--- | :--- |
| **Prometheus Registry** | `micrometer-registry-prometheus` is already in all 7 service `pom.xml` files. | None — reuse as-is. |
| **Actuator Exposure** | All 7 services already expose `health,prometheus`. `api-gateway` already blocks `/api/*/actuator/**` (`403 ENDPOINT_FORBIDDEN`). | Keep `/actuator/prometheus` local/internal; document gateway `/actuator/prometheus` production isolation (`management.server.port` / NetworkPolicy). |
| **Custom Business & Infra Metrics** | All 7 services + `outbox-starter` + `messaging-starter` + Resilience4j already emit low-cardinality counters, gauges, and timers (`docs/metrics.md`). | None — reuse all existing metric names and tags without duplicating. |
| **HTTP Latency Histograms (`p50`/`p95`/`p99`)** | **Missing:** `percentiles-histogram` is not enabled on `http.server.requests` (or `spring.cloud.gateway.requests`), so `http_server_requests_seconds_bucket` is not exported. | Enable `management.metrics.distribution.percentiles-histogram.http.server.requests: true` with bounded `slo` buckets (`10ms, 25ms, 50ms, 100ms, 250ms, 500ms, 1s, 2.5s, 5s`) across all 7 services (plus `spring.cloud.gateway.requests: true` on `api-gateway`). |
| **Consistent `application` Label** | **Missing:** `management.metrics.tags.application` is not configured. | Set `management.metrics.tags.application: ${spring.application.name}` on all 7 services so every series carries consistent `application` + Prometheus `job` / `instance` labels. |
| **Cardinality Controls** | Custom metrics already use bounded enums. | Keep URI templating enabled (Spring Boot default) and use explicit bounded SLO buckets (9 buckets instead of 60+ default Micrometer histogram buckets) to prevent time-series explosion. |

---

## 3. Local Scrape Topology & Compose Architecture

In local development, Docker Compose runs stateful infrastructure (`postgres`, `redis`, `kafka`, `elasticsearch`) and the observability containers (`prometheus`, `grafana`), while the 7 Spring Boot services run on the host (`127.0.0.1:8080–8086`).

```mermaid
flowchart LR
    subgraph Host["macOS Host (arm64) — 7 Spring Boot Services"]
        GW["api-gateway :8080"]
        CAT["catalog-service :8081"]
        SRC["search-service :8082"]
        CRT["cart-service :8083"]
        INV["inventory-service :8084"]
        ORD["order-service :8085"]
        PAY["payment-service :8086"]
    end

    subgraph Compose["Docker Compose (observability profile)"]
        PROM["Prometheus :9090\nprom/prometheus:v3.2.1"]
        GRAF["Grafana :3001->3000\ngrafana/grafana:11.5.2"]
    end

    PROM -->|"scrape /actuator/prometheus\nvia host.docker.internal:8080..8086"| Host
    GRAF -->|"PromQL over flashcart-net\nhttp://prometheus:9090"| PROM
```

### Container Specifications (`infra/docker-compose.yml`, `profiles: ["observability"]`)

| Service | Image (`arm64` native) | Memory Limit | Host Port | Volume / Persistence | Healthcheck |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `prometheus` | `prom/prometheus:v3.2.1` | `512m` | `127.0.0.1:${PROMETHEUS_PORT:-9090}:9090` | `prometheus_data` (`--storage.tsdb.retention.time=7d`), `./prometheus/prometheus.yml` (`:ro`) | `wget -qO- http://127.0.0.1:9090/-/healthy` |
| `grafana` | `grafana/grafana:11.5.2` | `512m` | `127.0.0.1:${GRAFANA_PORT:-3001}:3000` | `grafana_data`, `./grafana/provisioning` (`:ro`), `./grafana/dashboards` (`:ro`) | `wget -qO- http://127.0.0.1:3000/api/health` |

- **Why port `3001` for Grafana:** `api-gateway` CORS defaults reserve `http://localhost:3000` for a frontend dev server; binding Grafana to `127.0.0.1:3001` avoids port collisions while remaining overridable via `GRAFANA_PORT`.
- **Host networking:** `prometheus` includes `extra_hosts: ["host.docker.internal:host-gateway"]` so `host.docker.internal:8080..8086` works on both macOS Docker Desktop and Linux Docker.
- **Grafana credentials:** Local-dev defaults `GF_SECURITY_ADMIN_USER=${GRAFANA_ADMIN_USER:-admin}` and `GF_SECURITY_ADMIN_PASSWORD=${GRAFANA_ADMIN_PASSWORD:-admin}` with anonymous viewer disabled and sign-up disabled (`GF_USERS_ALLOW_SIGN_UP=false`).

### Makefile Targets (`Makefile`)
- `make up-obs`: Starts `prometheus` and `grafana` under `--profile observability` (`$(COMPOSE) --profile observability up -d --wait prometheus grafana`) without forcing the heavier `1024m` Kibana container unless `make up-kibana` is requested.
- `make down-obs`: Stops `prometheus` and `grafana` (`$(COMPOSE) --profile observability stop prometheus grafana`) cleanly without stopping PostgreSQL, Redis, Kafka, or Elasticsearch.

---

## 4. Auto-Provisioned Grafana Data Source & 5 Dashboards

- **Data source:** `infra/grafana/provisioning/datasources/prometheus.yml` provisions `Prometheus` (`uid: flashcart-prometheus`, `url: http://prometheus:9090`, `isDefault: true`, `editable: false`).
- **Dashboard provider:** `infra/grafana/provisioning/dashboards/dashboards.yml` loads all JSON files from `/var/lib/grafana/dashboards` into folder `FlashCart`.

| Dashboard JSON | Title | Key Panels & Verified Metric Names |
| :--- | :--- | :--- |
| `01-overview.json` | **FlashCart — Overview** | Targets UP (`up`), RPS by service (`rate(http_server_requests_seconds_count[1m])`), 5xx error rate, HTTP p50/p95/p99 latency (`http_server_requests_seconds_bucket`), JVM heap usage (`jvm_memory_used_bytes{area="heap"}`), Gateway blocked/rate-limited requests (`gateway_blocked_requests_total`, `gateway_rate_limited_total`). |
| `02-orders-saga.json` | **FlashCart — Orders & Saga** | Order REST operations (`order_operations_total`), Saga started vs. completed (`saga_started_total`, `saga_completed_total`), Saga retries & compensations (`saga_step_retries_total`, `saga_compensations_total`), manual intervention counter (`saga_manual_intervention_total`), Payment charge outcomes & pending `UNKNOWN` (`payment_charges_total`, `payment_unknown_pending`), active SSE connections & frames (`order_sse_active_connections`, `order_sse_events_sent_total`). |
| `03-cache-inventory.json` | **FlashCart — Cache & Inventory** | 5m Cart Catalog Cache hit ratio (errors excluded), cache outcomes (`cart_catalog_cache_requests_total`), cache error rate, inventory reservations by action/outcome (`inventory_reservations_total`), out-of-stock ratio, reservation expiry rate (`inventory_reservations_expired_total`), search query RPS & latency (`search_query_requests_total`). |
| `04-kafka-outbox.json` | **FlashCart — Kafka & Outbox** | Outbox pending depth (`outbox_pending_events`), oldest pending age (`outbox_oldest_pending_age_seconds`), Kafka consumer outcomes (`messaging_consumer_records_total`), consumer retries (`messaging_consumer_retries_total`), DLT publications (`messaging_consumer_dlt_total`), outage pauses (`messaging_consumer_outage_pauses_total`), consumer lag (`kafka_consumer_fetch_manager_records_lag_max`, `messaging_consumer_lag_seconds_sum / _count`). |
| `05-resilience.json` | **FlashCart — Resilience** | Resilience4j circuit breaker state (`resilience4j_circuitbreaker_state`) & failure rate (`resilience4j_circuitbreaker_failure_rate`), retry outcomes (`resilience4j_retry_calls_total`), bulkhead available calls (`resilience4j_bulkhead_available_concurrent_calls`), stale cart fallback rate (`cart_catalog_cache_requests_total{outcome="stale_fallback"}`), gateway downstream 502/503/504 errors (`gateway_downstream_errors_total`) & Redis rate-limiter errors (`gateway_rate_limiter_errors_total`). |

---

## 5. File List

### Added Files
1. `infra/prometheus/prometheus.yml` — scrape config for all 7 FlashCart services + Prometheus self-scrape.
2. `infra/grafana/provisioning/datasources/prometheus.yml` — auto-provisioned Prometheus datasource.
3. `infra/grafana/provisioning/dashboards/dashboards.yml` — auto-provisioned dashboard folder provider.
4. `infra/grafana/dashboards/01-overview.json`
5. `infra/grafana/dashboards/02-orders-saga.json`
6. `infra/grafana/dashboards/03-cache-inventory.json`
7. `infra/grafana/dashboards/04-kafka-outbox.json`
8. `infra/grafana/dashboards/05-resilience.json`

### Modified Files
1. `infra/docker-compose.yml` — add `prometheus` and `grafana` under `observability` profile with `arm64` images, `512m` memory limits, volumes, and healthchecks.
2. `Makefile` — add `up-obs` and `down-obs` targets.
3. `.env.example` (and `.env` non-destructively) — document `PROMETHEUS_PORT=9090`, `GRAFANA_PORT=3001`, `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD`.
4. All 7 service `application.yml` files (`api-gateway`, `catalog-service`, `search-service`, `cart-service`, `inventory-service`, `order-service`, `payment-service`) — add `management.metrics.tags.application: ${spring.application.name}` and bounded `http.server.requests` SLO histogram buckets (`10ms..5s`), plus `spring.cloud.gateway.requests` histogram on `api-gateway`.
5. `docs/metrics.md` — document Prometheus/Grafana URLs, HTTP histogram configuration, `application` label convention, and `make up-obs` / `make down-obs`.

---

## 6. Acceptance & Verification Plan

1. **Config & JSON validation:** Validate `docker compose --profile observability config`, `promtool check config` (inside Prometheus container), and `jq empty infra/grafana/dashboards/*.json`.
2. **Focused service check:** Compile affected modules (no full-reactor rebuild) and verify `/actuator/prometheus` exports `http_server_requests_seconds_bucket{...,application="..."}` on a live service.
3. **Live observability stack verification:**
   - Run `make up-obs` and verify `prometheus` (`9090`) and `grafana` (`3001`) are healthy.
   - Start representative local services (or full 7-service stack), drive representative traffic (`tools/e2e/place-order.sh`), and verify:
     - Prometheus `/api/v1/targets` shows scraped targets `UP`.
     - Prometheus `/api/v1/query` returns non-empty values for `http_server_requests_seconds_bucket`, `cart_catalog_cache_requests_total`, `saga_completed_total`, and `outbox_pending_events`.
     - Grafana `/api/search` lists all 5 auto-provisioned dashboards and `/api/datasources` lists `Prometheus`.
   - Cleanly stop temporary Java services and verify `make down-obs` stops Prometheus/Grafana while preserving core infra.
