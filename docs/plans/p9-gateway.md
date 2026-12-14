# Phase 9 — Reactive Spring Cloud API Gateway (`p9-gateway`)

> **Status:** Completed — reactive `api-gateway` routing, path rewriting, fail-closed edge access control, `X-Request-Id` propagation + downstream MDC logging, restricted CORS, RFC 7807 `502`/`503`/`504` handling, and WireMock integration tests (`6/6`) verified.  
> **Depends On:** Completed Phases 0–8 (`api-gateway` on port `8080` with `spring-cloud-starter-gateway-server-webflux`, Spring Boot `3.5.16`, Spring Cloud `2025.0.3`).  
> **Goal:** Implement a non-blocking, fail-closed Spring Cloud Gateway on port `8080` routing `/api/catalog/**`, `/api/search/**`, `/api/cart/**`, and `/api/orders/**` to downstream services with explicit path rewriting, `X-Request-Id` generation/validation/propagation + MDC logging, restricted CORS, RFC 7807 `ProblemDetail` error handling for `502`/`503`/`504`, and trusted identity boundaries.

---

## 1. Architecture Decision: Are Eureka and Spring Cloud Config Necessary Before Kubernetes?

### Decision: **No — Do NOT Introduce Eureka or Spring Cloud Config**

| Component | Recommendation | Engineering Justification |
| :--- | :--- | :--- |
| **Netflix Eureka (Service Registry)** | **Skip** | Kubernetes provides native DNS service discovery (`http://catalog-service:8081`), `Service`/`EndpointSlice` load balancing, and pod readiness probes built into the platform. Running Eureka adds a stateful JVM registry cluster to deploy, monitor, and secure, introduces split-brain/cache-staleness failure modes, and becomes redundant the moment FlashCart moves to Kubernetes. Locally, configurable env-backed URLs (`CATALOG_SERVICE_URL`, `SEARCH_SERVICE_URL`, `CART_SERVICE_URL`, `ORDER_SERVICE_URL`) give deterministic routing with zero extra containers. |
| **Spring Cloud Config Server** | **Skip** | Kubernetes `ConfigMap` and `Secret` (managed via GitOps / External Secrets in production) already provide declarative, versioned configuration and secret injection via environment variables—matching FlashCart's existing `${ENV_VAR:default}` pattern in every `application.yml`. Adding Config Server creates a single-point-of-failure bootstrap dependency and duplicates K8s-native secret management. |

---

## 2. Route Table, Path Rewriting & Blocked Surface

### 2.1 Public Allowlisted Routes (Configurable Downstream URLs)

| Public Gateway Path | Downstream Service | Configurable Base URI | Path Rewrite Rule |
| :--- | :--- | :--- | :--- |
| `/api/catalog/products`, `/api/catalog/products/**` | `catalog-service` | `${CATALOG_SERVICE_URL:http://127.0.0.1:8081}` | `RewritePath=/api/catalog/(?<segment>.*), /$\{segment}` |
| `/api/catalog/categories`, `/api/catalog/categories/**` | `catalog-service` | `${CATALOG_SERVICE_URL:http://127.0.0.1:8081}` | `RewritePath=/api/catalog/(?<segment>.*), /$\{segment}` |
| `/api/search`, `/api/search/**` *(excluding `/admin/**`)* | `search-service` | `${SEARCH_SERVICE_URL:http://127.0.0.1:8082}` | `RewritePath=/api/search(?<segment>/?.*), /search$\{segment}` |
| `/api/cart`, `/api/cart/**` | `cart-service` | `${CART_SERVICE_URL:http://127.0.0.1:8083}` | `RewritePath=/api/cart(?<segment>/?.*), /cart$\{segment}` |
| `/api/orders`, `/api/orders/**` *(excluding `/admin/**`)* | `order-service` | `${ORDER_SERVICE_URL:http://127.0.0.1:8085}` | `RewritePath=/api/orders(?<segment>/?.*), /orders$\{segment}` |

### 2.2 Explicitly Blocked Endpoints (Fail-Closed `403 Forbidden` ProblemDetail)
A high-precedence reactive `GlobalFilter` (`EdgeAccessControlFilter`) inspects the normalized request path **before** routing and rejects any request matching:
- Internal endpoints: `/internal/**`, `/api/*/internal/**` (blocks `catalog-service` `/internal/products/export`)
- Admin endpoints: `/admin/**`, `/api/*/admin/**` (blocks `search-service` `/admin/reindex` and `order-service` `/admin/dlt/**`)
- Direct Payment & Simulated Gateway endpoints: `/payment/**`, `/payments/**`, `/sim-gateway/**`, `/api/payment/**`, `/api/payments/**`, `/api/sim-gateway/**`
- Direct Inventory endpoints: `/inventory/**`, `/api/inventory/**`
- Downstream Actuator endpoints: `/api/*/actuator/**` *(gateway's own `/actuator/health` and `/actuator/prometheus` remain accessible locally)*

Additionally, all public routes strip internal/admin credential headers (`X-Admin-Token`, `X-Internal-Token`) so external callers cannot smuggle them downstream.

---

## 3. Cross-Cutting Non-Blocking Filters & Error Handling

### 3.1 `X-Request-Id` Correlation & MDC Logging
- **`RequestIdGlobalFilter` (reactive, `Ordered.HIGHEST_PRECEDENCE`):**
  - Reads incoming `X-Request-Id`. If present and matches `^[A-Za-z0-9._-]{1,64}$`, preserves it; otherwise generates a fresh `UUID.randomUUID().toString()`.
  - Mutates the downstream request header (`X-Request-Id`) and sets `X-Request-Id` on the HTTP response header.
  - Logs `[requestId=<id>] method=<method> path=<path> status=<status> durationMs=<ms>` non-blockingly via `Mono.fromRunnable` on `doFinally`.
- **Downstream Service Log Propagation:**
  - Add a reusable `RequestIdMdcFilter` (`OncePerRequestFilter`) in `common` (or enabled in `catalog-service`, `search-service`, `cart-service`, `order-service`) that puts `X-Request-Id` into SLF4J `MDC` (`requestId`), echoes `X-Request-Id` in responses, and clears `MDC` in `finally`, paired with `logging.pattern.level: "%5p [${spring.application.name:},%X{requestId:-}]"` in service configs.

### 3.2 Trusted Identity Boundary (`X-User-Id`)
- Controlled by `flashcart.gateway.identity.allow-unverified-user-header` (**default `false` — fail-closed**).
- **Default / Production (`false`):** Any client-supplied `X-User-Id` header is **stripped** at the gateway edge so external clients cannot spoof another user's cart or orders until JWT/OAuth2 validation is implemented.
- **Local Development Only (`application-local.yml` sets `allow-unverified-user-header: true`):** Accepts `X-User-Id` matching `^[A-Za-z0-9._-]{1,64}$` and forwards it to `cart-service` and `order-service`; rejects malformed `X-User-Id` with `400 Bad Request` ProblemDetail.

### 3.3 Restricted CORS (`GatewayCorsConfig`)
- Configured via `flashcart.gateway.cors.*`:
  - `allowed-origins`: default `http://localhost:3000,http://127.0.0.1:3000` (explicit allowlist—never `*`).
  - `allowed-methods`: `GET, POST, PUT, PATCH, DELETE, OPTIONS`.
  - `allowed-headers`: `Content-Type, Authorization, Idempotency-Key, X-Request-Id, X-User-Id`.
  - `exposed-headers`: `X-Request-Id`.
  - `allow-credentials`: `true`, `max-age`: `3600s`.

### 3.4 Non-Blocking Downstream Timeouts & Consistent RFC 7807 `ProblemDetail` (`502` / `503` / `504`)
- Reactive Netty `HttpClient` timeouts configured via `spring.cloud.gateway.server.webflux.httpclient`:
  - `connect-timeout: 2000` (ms)
  - `response-timeout: 5s`
- **`GatewayProblemDetailExceptionHandler` (`ErrorWebExceptionHandler`, `@Order(-2)`):**
  - Maps `ConnectException` / `UnknownHostException` / `PrematureCloseException` / `ClosedChannelException` -> **`502 Bad Gateway`** (`DOWNSTREAM_BAD_GATEWAY`).
  - Maps `NotFoundException` / `503` -> **`503 Service Unavailable`** (`DOWNSTREAM_UNAVAILABLE`).
  - Maps `TimeoutException` / `ReadTimeoutException` / `504` -> **`504 Gateway Timeout`** (`DOWNSTREAM_TIMEOUT`).
  - Serializes RFC 7807 `application/problem+json` (`type`, `title`, `status`, `detail`, `instance`, `errorCode`, `requestId`, `timestamp`) fully non-blockingly via `DataBufferFactory`.

### 3.5 Gateway Metrics (`GatewayMetrics`)
- Spring Cloud Gateway built-in `spring_cloud_gateway_requests_seconds` + custom low-cardinality counters:
  - `gateway_blocked_requests_total{category}` (`internal`, `admin`, `payment`, `inventory`, `actuator`)
  - `gateway_downstream_errors_total{status}` (`502`, `503`, `504`)

---

## 4. File List

### New Files in `api-gateway` (8)
1. `api-gateway/src/main/resources/application-local.yml` (enables temporary `X-User-Id` forwarding strictly for local profile)
2. `api-gateway/src/main/java/com/flashcart/gateway/config/GatewayProperties.java`
3. `api-gateway/src/main/java/com/flashcart/gateway/config/GatewayRoutesConfig.java` (explicit reactive `RouteLocator` with `RewritePath` and header stripping)
4. `api-gateway/src/main/java/com/flashcart/gateway/metrics/GatewayMetrics.java`
5. `api-gateway/src/main/java/com/flashcart/gateway/filter/RequestIdGlobalFilter.java`
6. `api-gateway/src/main/java/com/flashcart/gateway/filter/EdgeAccessControlFilter.java` (blocks internal/admin/payment/inventory/actuator + enforces `X-User-Id` boundary)
7. `api-gateway/src/main/java/com/flashcart/gateway/error/GatewayProblemDetailExceptionHandler.java`
8. `api-gateway/src/test/java/com/flashcart/gateway/ApiGatewayIntegrationTest.java` (WireMock + `WebTestClient`: routing, path rewriting, `X-Request-Id` generation/validation/propagation, CORS allowed/disallowed origins, blocked internal/admin/payment/inventory paths, `X-User-Id` stripping by default vs. local-dev forwarding, `502`/`504` ProblemDetail responses, Actuator metrics)

### New Shared Log-Correlation Helper + Downstream Wiring (5)
9. `common/src/main/java/com/flashcart/common/web/RequestIdMdcFilter.java` (servlet `OncePerRequestFilter` putting `X-Request-Id` into SLF4J `MDC` and echoing response header; zero extra Spring dependencies beyond optional servlet filter or per-service lightweight bean)
10. `api-gateway/pom.xml` (add `wiremock-standalone` test dependency)
11. `api-gateway/src/main/resources/application.yml` (downstream URIs, Netty timeouts, CORS, fail-closed identity default, Actuator)
12. `catalog-service`, `search-service`, `cart-service`, `order-service` `application.yml` (add `logging.pattern.level` with `%X{requestId:-}` + register `RequestIdMdcFilter` bean)
13. `docs/metrics.md` & `docs/plans/p9-gateway.md` (update metrics & mark `Completed`)

---

## 5. Verification Plan (Progressive Testing Policy)
1. Focused gateway tests: `./mvnw -pl api-gateway -am test`
2. Affected downstream smoke compile/verify: `./mvnw -pl api-gateway,common -am verify`
3. Focused MDC verification on downstream service (`order-service` / `catalog-service` compile + targeted test).
