# Phase 12.1 — Multi-Stage Containerization of All Seven FlashCart Services

**Status:** Completed (All 7 `linux/arm64` images built, verified non-root `10001:10001` & `healthy`, cached rebuild measured)  
**Scope:** `.dockerignore`, 7 per-service multi-stage `Dockerfile`s (`api-gateway`, `catalog-service`, `search-service`, `cart-service`, `inventory-service`, `order-service`, `payment-service`), `Makefile` (`images` & `image` targets), and `docs/containerization.md`

---

## 1. Why Multi-Stage Layered Container Images?

Shipping raw Maven fat JARs inside full JDK images wastes hundreds of megabytes per service, forces full layer re-uploads on every 1-line Java edit, and expands the runtime attack surface with compilers and build tools. Using **multi-stage BuildKit builds** paired with **Spring Boot 3.5 `jarmode=tools` layered extraction** gives us:
- **Slim JRE-only runtime images** (`eclipse-temurin:21.0.6_7-jre-alpine`, native `linux/arm64`) with zero build tools or Maven caches inside the final image.
- **Fast incremental rebuilds:** BuildKit caches `/root/.m2/repository` across all 7 services, and extracting `dependencies/`, `spring-boot-loader/`, `snapshot-dependencies/`, and `application/` into separate Docker layers means a source-only edit invalidates only the tiny `application/` layer.
- **Hardened container runtime:** Non-root UID `10001`, exec-form `ENTRYPOINT` (proper `SIGTERM` signal handling for graceful shutdown), container-aware JVM heap flags (`-XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError`), built-in `/actuator/health` `HEALTHCHECK`, and strict `.dockerignore` excluding `.env` and build artifacts.

---

## 2. Multi-Stage Dockerfile Architecture (All 7 Services)

Each service gets its own explicit `<service>/Dockerfile`, built with the **repository root `.`** as Docker build context (`docker build --platform linux/arm64 -f <service>/Dockerfile .`) so Maven can resolve parent `pom.xml`, `mvnw`, and shared modules (`common`, `outbox-starter`, `messaging-starter`).

```mermaid
flowchart LR
    subgraph Stage1["Stage 1: builder (eclipse-temurin:21.0.6_7-jdk-jammy)"]
        M1["Copy mvnw, .mvn, all pom.xml"] --> M2["Copy shared modules + target service src"]
        M2 --> M3["BuildKit cache mount /root/.m2\n./mvnw -pl <svc> -am package -DskipTests -B"]
        M3 --> M4["java -Djarmode=tools -jar app.jar\nextract --layers --launcher --destination extracted"]
    end

    subgraph Stage2["Stage 2: runtime (eclipse-temurin:21.0.6_7-jre-alpine)"]
        R1["Non-root user flashcart (10001:10001)"] --> R2["COPY dependencies/ (cached)"]
        R2 --> R3["COPY spring-boot-loader/"]
        R3 --> R4["COPY snapshot-dependencies/"]
        R4 --> R5["COPY application/ (changes only on code edit)"]
        R5 --> R6["USER 10001 + HEALTHCHECK + exec ENTRYPOINT"]
    end

    M4 --> R2
```

### Base Images & Runtime Settings
- **Builder image (version-pinned):** `eclipse-temurin:21.0.6_7-jdk-jammy` (official multi-arch `linux/arm64` + `linux/amd64`).
- **Runtime image (version-pinned):** `eclipse-temurin:21.0.6_7-jre-alpine` (official multi-arch `linux/arm64` + `linux/amd64`; includes BusyBox `wget` for `HEALTHCHECK` without installing extra packages).
- **Non-root user:** `addgroup -g 10001 -S flashcart && adduser -u 10001 -S -G flashcart flashcart`, `USER 10001:10001`.
- **Exec-form Entrypoint & Container-Aware JVM:**
  ```dockerfile
  ENTRYPOINT ["java", \
    "-XX:+UseContainerSupport", \
    "-XX:MaxRAMPercentage=75.0", \
    "-XX:+ExitOnOutOfMemoryError", \
    "-Djava.security.egd=file:/dev/./urandom", \
    "org.springframework.boot.loader.launch.JarLauncher"]
  ```
  *(Supports additional runtime flags via standard `JAVA_TOOL_OPTIONS` without overriding the entrypoint.)*
- **Healthcheck (per service port `8080–8086`):**
  ```dockerfile
  HEALTHCHECK --interval=15s --timeout=3s --start-period=30s --retries=3 \
    CMD wget -qO- http://127.0.0.1:<PORT>/actuator/health || exit 1
  ```
- **No embedded secrets:** `.dockerignore` blocks `.env`, `.env.*` (except `.env.example` which is also excluded from build context), `**/target/`, `docs/`, `tools/`, `infra/`, `.git`, and IDE files. All DB passwords, tokens, and URLs are injected strictly at runtime via environment variables.

### Service Matrix & Build Dependencies

| Service | Port | Shared Modules Required (`-am`) | Image Name |
| :--- | :--- | :--- | :--- |
| `api-gateway` | `8080` | *(parent only)* | `flashcart/api-gateway:<tag>` |
| `catalog-service` | `8081` | `common`, `outbox-starter` | `flashcart/catalog-service:<tag>` |
| `search-service` | `8082` | `common`, `messaging-starter` | `flashcart/search-service:<tag>` |
| `cart-service` | `8083` | `common` | `flashcart/cart-service:<tag>` |
| `inventory-service` | `8084` | `common`, `outbox-starter`, `messaging-starter` | `flashcart/inventory-service:<tag>` |
| `order-service` | `8085` | `common`, `outbox-starter`, `messaging-starter` | `flashcart/order-service:<tag>` |
| `payment-service` | `8086` | `common`, `outbox-starter`, `messaging-starter` | `flashcart/payment-service:<tag>` |

---

## 3. Reproducible Tagging & Makefile Targets

- `IMAGE_PREFIX ?= flashcart`
- `IMAGE_TAG ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo 0.0.1-dev)`
- `IMAGE_PLATFORM ?= linux/arm64`
- **`make images`:** Builds all 7 service images sequentially with `DOCKER_BUILDKIT=1`, tagging each as `$(IMAGE_PREFIX)/<service>:$(IMAGE_TAG)`.
- **`make image SERVICE=<service>`:** Rebuilds a single targeted service image (e.g., `make image SERVICE=order-service IMAGE_TAG=0.0.1-dev`).

---

## 4. Future `linux/amd64` & Multi-Platform AWS Builds (`docs/containerization.md`)

Document the exact `docker buildx` workflow for AWS EKS / ECR:
- **AWS Graviton (`arm64`) EKS nodes:** Same `linux/arm64` image runs natively with zero emulation and better price/performance.
- **x86_64 (`amd64`) or mixed EKS clusters:** Use `docker buildx build --platform linux/amd64,linux/arm64 --push -t <account>.dkr.ecr.<region>.amazonaws.com/flashcart/<service>:<git-sha> -f <service>/Dockerfile .` with registry/GitHub Actions cache (`--cache-from` / `--cache-to`).

---

## 5. File List

### Added Files
1. `.dockerignore`
2. `api-gateway/Dockerfile`
3. `catalog-service/Dockerfile`
4. `search-service/Dockerfile`
5. `cart-service/Dockerfile`
6. `inventory-service/Dockerfile`
7. `order-service/Dockerfile`
8. `payment-service/Dockerfile`
9. `docs/containerization.md`

### Modified Files
1. `Makefile` — add `images` and `image` targets (`DOCKER_BUILDKIT=1`, reproducible `IMAGE_TAG`, `IMAGE_PLATFORM=linux/arm64`).

---

## 6. Acceptance & Verification Plan

1. **Build all 7 images:** Run `make images` and verify exit `0` across all 7 services.
2. **Architecture & size verification:** Inspect every built image with `docker image inspect` (`Architecture == arm64`, `Os == linux`, `Config.User == 10001:10001`) and record exact image sizes (`docker images`).
3. **Non-root & startup health verification:** Run representative service container(s) (e.g., `api-gateway` and `order-service` connected to `flashcart-net`) and verify:
   - `id -u` inside container == `10001` (non-root)
   - Docker `HEALTHCHECK` reaches `healthy` (`/actuator/health` -> `200 UP`)
   - No `.env` or secret files exist inside the container image.
4. **Cached rebuild duration:** Make a trivial comment/log-line change in one service, run `make image SERVICE=<service>`, measure cached rebuild time (verifying BuildKit Maven cache + `dependencies/` layer cache hit), then revert the temporary change cleanly.
