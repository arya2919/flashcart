# Phase 0 — Maven Multi-Module Skeleton (`p0-skeleton`)

## Why This Structure

In a microservices repo, consistency across services is what keeps local development and CI predictable:
- **Parent `pom.xml` with BOMs:** Importing both `spring-boot-dependencies` and `spring-cloud-dependencies` in `<dependencyManagement>` guarantees all 8 modules resolve compatible library versions without repeating version numbers.
- **Maven Wrapper (`only-script`):** Pins Maven `3.9.16` in `.mvn/wrapper/maven-wrapper.properties` without committing any binary `.jar` wrapper files to git.
- **`common` module (plain Java library):** Holds only shared Java `record` contracts (`ApiError`, `EventEnvelope`)—no Spring Boot repackaging, no main class, no business logic—so services stay decoupled.
- **Actuator + Prometheus from day one:** Every service exposes `/actuator/health` and `/actuator/prometheus` immediately (required by `AGENTS.md` Definition of Done).
- **Zero external infrastructure required in Phase 0:** No database, Redis, Kafka, or Elasticsearch starters are included yet, so all 7 services start cleanly standalone.

---

## 1. Stack Compatibility & OSS Support Status

> [!WARNING]
> **OSS EOL Notice (as of December 2026):**
> The currently approved stack in `AGENTS.md` (**Spring Boot `3.5.x` + Spring Cloud `2025.0.x` Northfields**) reached **OSS End-of-Life on June 30, 2026** (final OSS releases: `3.5.16` and `2025.0.3`; extended support is commercial-only through June 2032).
>
> **Recommended Supported Alternative:**
> - **Spring Boot `4.1.x` + Spring Cloud `2025.1.x` (Oakwood, `2025.1.2+`)** — active OSS support through **July 31, 2027** (or **Spring Boot `4.2.x` + Spring Cloud `2026.0.x` Paddington**).
>
> **Decision Needed:** Per your instruction, this plan **keeps the approved `AGENTS.md` stack (`3.5.16` / `2025.0.3`)** and does not modify `AGENTS.md`. If you approve upgrading to `4.1.x` / `2025.1.x`, we will update `AGENTS.md` and these pinned versions before implementing.

---

## 2. Pinned Versions & Build Configuration

| Component | Pinned Version | Notes |
| :--- | :--- | :--- |
| **Java** | `21` | Enforced via `maven-toolchains-plugin` + `<maven.compiler.release>21</maven.compiler.release>` |
| **Maven (Wrapper)** | `3.9.16` | `only-script` distribution (`mvn -N wrapper:wrapper -Dmaven=3.9.16 -Dtype=only-script`) |
| **Spring Boot BOM** | `3.5.16` | Final OSS release of `3.5.x` (`org.springframework.boot:spring-boot-dependencies`) |
| **Spring Cloud BOM** | `2025.0.3` | Final OSS release of `2025.0.x` Northfields (`org.springframework.cloud:spring-cloud-dependencies`) |
| **`maven-compiler-plugin`** | `3.14.0` | `<release>21</release>`, `<parameters>true</parameters>` |
| **`maven-surefire-plugin`** | `3.5.3` | Executes JUnit 5 tests (`spring-boot-starter-test`) |
| **`maven-toolchains-plugin`** | `3.2.0` | Requests `<jdk><version>21</version></jdk>` (requires `~/.m2/toolchains.xml` pointing to JDK 21) |
| **`spring-boot-maven-plugin`** | `3.5.16` | Configured with `repackage` goal in parent `<pluginManagement>`, activated **only** in the 7 service modules |

### Encoding & Compiler Properties (Parent `pom.xml`)
- `<project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>`
- `<project.reporting.outputEncoding>UTF-8</project.reporting.outputEncoding>`
- `<java.version>21</java.version>`
- `<maven.compiler.release>21</maven.compiler.release>`

---

## 3. Service & Port Mapping

| Module | Package | Port | Dependencies & Packaging |
| :--- | :--- | :--- | :--- |
| `common` | `com.flashcart.common` | N/A | Plain JAR library (no Spring Boot repackaging, no business logic) |
| `api-gateway` | `com.flashcart.gateway` | `8080` | `spring-cloud-starter-gateway-server-webflux` (WebFlux only—no Spring MVC), `spring-boot-starter-actuator`, `micrometer-registry-prometheus`, `spring-boot-starter-test`; executable JAR |
| `catalog-service` | `com.flashcart.catalog` | `8081` | `spring-boot-starter-web`, `spring-boot-starter-actuator`, `micrometer-registry-prometheus`, `spring-boot-starter-test`, `common`; executable JAR |
| `search-service` | `com.flashcart.search` | `8082` | Same as `catalog-service`; executable JAR |
| `cart-service` | `com.flashcart.cart` | `8083` | Same as `catalog-service`; executable JAR |
| `inventory-service` | `com.flashcart.inventory` | `8084` | Same as `catalog-service`; executable JAR |
| `order-service` | `com.flashcart.order` | `8085` | Same as `catalog-service`; executable JAR |
| `payment-service` | `com.flashcart.payment` | `8086` | Same as `catalog-service`; executable JAR |

*Note:* `spring-cloud-starter-gateway-server-webflux` is supported in Spring Cloud `2025.0.3` (introduced in `2025.0.x` to replace the deprecated `spring-cloud-starter-gateway` artifact). `api-gateway` will not include `spring-boot-starter-web`.

Each service's `application.yml` configures:
- `server.port` (per table above)
- `spring.application.name`
- `management.endpoints.web.exposure.include: health,prometheus`

---

## 4. Complete List of Files to Create (36 files)

### Root & Maven Wrapper (5 files)
1. `.gitignore`
2. `pom.xml`
3. `mvnw` *(executable, generated via `only-script` wrapper)*
4. `mvnw.cmd` *(generated via `only-script` wrapper)*
5. `.mvn/wrapper/maven-wrapper.properties` *(pinned to Maven `3.9.16`, `only-script`)*

### `common` Module (3 files)
6. `common/pom.xml`
7. `common/src/main/java/com/flashcart/common/error/ApiError.java`
8. `common/src/main/java/com/flashcart/common/event/EventEnvelope.java`

### `api-gateway` Module — Port `8080` (4 files)
9. `api-gateway/pom.xml`
10. `api-gateway/src/main/java/com/flashcart/gateway/ApiGatewayApplication.java`
11. `api-gateway/src/main/resources/application.yml`
12. `api-gateway/src/test/java/com/flashcart/gateway/ApiGatewayApplicationTests.java`

### `catalog-service` Module — Port `8081` (4 files)
13. `catalog-service/pom.xml`
14. `catalog-service/src/main/java/com/flashcart/catalog/CatalogServiceApplication.java`
15. `catalog-service/src/main/resources/application.yml`
16. `catalog-service/src/test/java/com/flashcart/catalog/CatalogServiceApplicationTests.java`

### `search-service` Module — Port `8082` (4 files)
17. `search-service/pom.xml`
18. `search-service/src/main/java/com/flashcart/search/SearchServiceApplication.java`
19. `search-service/src/main/resources/application.yml`
20. `search-service/src/test/java/com/flashcart/search/SearchServiceApplicationTests.java`

### `cart-service` Module — Port `8083` (4 files)
21. `cart-service/pom.xml`
22. `cart-service/src/main/java/com/flashcart/cart/CartServiceApplication.java`
23. `cart-service/src/main/resources/application.yml`
24. `cart-service/src/test/java/com/flashcart/cart/CartServiceApplicationTests.java`

### `inventory-service` Module — Port `8084` (4 files)
25. `inventory-service/pom.xml`
26. `inventory-service/src/main/java/com/flashcart/inventory/InventoryServiceApplication.java`
27. `inventory-service/src/main/resources/application.yml`
28. `inventory-service/src/test/java/com/flashcart/inventory/InventoryServiceApplicationTests.java`

### `order-service` Module — Port `8085` (4 files)
29. `order-service/pom.xml`
30. `order-service/src/main/java/com/flashcart/order/OrderServiceApplication.java`
31. `order-service/src/main/resources/application.yml`
32. `order-service/src/test/java/com/flashcart/order/OrderServiceApplicationTests.java`

### `payment-service` Module — Port `8086` (4 files)
33. `payment-service/pom.xml`
34. `payment-service/src/main/java/com/flashcart/payment/PaymentServiceApplication.java`
35. `payment-service/src/main/resources/application.yml`
36. `payment-service/src/test/java/com/flashcart/payment/PaymentServiceApplicationTests.java`

---

## 5. Verification Plan

1. **Java & Wrapper check:**
   - Verify `java -version` reports Java 21 and `./mvnw -version` runs as an executable script reporting Maven `3.9.16` on Java 21.
2. **Clean build & JUnit 5 test execution:**
   - Run `./mvnw clean verify` from the repo root.
   - Confirm all 8 modules build cleanly, `common` produces a plain JAR (not repackaged), all 7 services produce executable JARs, and Surefire executes **7 passing tests with 0 failures, 0 errors, and 0 skipped**.
   - Also run `./mvnw -q verify` to confirm quiet-mode acceptance passes.
3. **Standalone executable JAR startup & endpoints (no Postgres/Redis/Kafka/Elasticsearch):**
   - Start each of the 7 executable JARs (`java -jar <service>/target/<service>-0.0.1-SNAPSHOT.jar`), recording each PID.
   - Verify `GET http://localhost:<port>/actuator/health` returns HTTP `200` with `{"status":"UP"}`.
   - Verify `GET http://localhost:<port>/actuator/prometheus` returns HTTP `200` with Prometheus metrics output.
4. **Process cleanup:**
   - Stop all 7 background Java processes by PID and confirm ports `8080`–`8086` are released.
