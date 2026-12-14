# FlashCart — Agent Instructions (`AGENTS.md`)

This file is the permanent contract for every session on **FlashCart**. Follow these rules strictly. Always explain the **why** before the **how**.

---

## 1. Project Summary

**FlashCart** is a distributed e-commerce backend built as a hands-on learning project in microservices and distributed systems. Its goal is to implement production-grade patterns—service isolation, event-driven workflows, idempotency, observability, and containerized deployment—on a local Apple Silicon (`arm64`) machine before deploying to Kubernetes/AWS.

### Service Map

| Service | Port | Responsibility |
| :--- | :--- | :--- |
| `api-gateway` | `8080` | Single entry point: request routing, rate limiting, auth/header propagation, and cross-cutting edge concerns. |
| `catalog` | `8081` | Source of truth for products, categories, pricing, and product metadata; publishes catalog change events. |
| `search` | `8082` | Full-text and faceted product search backed by Elasticsearch; consumes catalog events to keep its index in sync. |
| `cart` | `8083` | Shopping cart state per user/session backed by Redis (fast reads/writes, TTL expiry). |
| `inventory` | `8084` | Stock levels, reservations, and release/commit workflows to prevent overselling. |
| `order` | `8085` | Order lifecycle orchestration (checkout, state transitions, saga coordination across inventory and payment). |
| `payment` | `8086` | Payment authorization/capture integration, payment ledger, and emitting payment outcome events. |

---

## 2. Tech Rules

- **Language:** Java 21 (LTS, Eclipse Temurin `arm64`).
- **Spring Boot:** **3.5.x** (latest stable 3.x release line).
  - *Why:* Full Java 21 LTS support (including virtual threads), Spring Framework 6.2, built-in structured logging, first-class Testcontainers/Docker Compose integration, and the most mature 3.x ecosystem without breaking 4.0 migrations.
- **Spring Cloud:** **2025.0.x (Northfields)** release train, managed via the Spring Cloud BOM so transitive versions stay aligned with Spring Boot 3.5.x.
- **Build System:** Maven multi-module repository with a parent `pom.xml` and Maven Wrapper (`./mvnw`) committed to the repo.
- **Dependency Injection:** **Constructor injection only.** Never use `@Autowired` on fields.
- **DTOs:** Use Java `record`s for all request/response DTOs and Kafka event payloads.
- **No Lombok:** Do not add Lombok dependencies or annotations. Use Java 21 `record`s, explicit constructors, and standard SLF4J loggers.
- **Database Migrations:** **Flyway** for every schema change. Never set `spring.jpa.hibernate.ddl-auto` to anything beyond `validate` (`validate` or `none` only).
- **Integration Tests:** Use **Testcontainers** for real PostgreSQL, Redis, Kafka, and Elasticsearch dependencies—no H2 in-memory substitutes for Postgres.
- **Container Images:** **`arm64`-compatible images only** (native Apple Silicon support; no `amd64`-only images requiring Rosetta emulation).

---

## 3. Architecture Rules

- **Database per Service:** Each service owns its own dedicated database/datastore.
- **Strict Data Isolation:** No service may ever read from or write to another service's database tables directly.
- **Communication Channels:** Services communicate **only** via synchronous **REST** (HTTP/JSON) or asynchronous **Kafka** events.
- **Idempotent Consumers:** Every Kafka consumer must be idempotent (safe to process the same message more than once without duplicating side effects).
- **Idempotent Write Endpoints:** Every write endpoint (`POST`, `PUT`, `PATCH`, `DELETE`) that can be retried by a client or upstream service must accept and enforce an `Idempotency-Key` HTTP header.

---

## 4. Process Rules

- **Plan Before Large Changes:** For any task touching **more than 3 files**, write a concise implementation plan to `docs/plans/<phase>-<task>.md` and **wait for explicit user approval** before editing code.
- **Small Atomic Commits:** One task = one small, focused commit.
- **No Destructive Commands Without Asking:** Never run destructive commands (e.g., `rm -rf`, `git reset --hard`, `git push --force`, dropping databases/volumes) without asking the user first.
- **Verification Commands:** After every task, print the exact commands the user should run to verify the change (build, tests, health/metrics checks).

### Progressive Testing Policy

- **During implementation:** Compile affected modules and run focused tests only.
- **When fixing bugs:** Rerun the relevant failing tests.
- **At checkpoint completion:** Run affected-module verification (e.g., `./mvnw -pl <module> -am verify`).
- **Full-reactor verification:** Run full-reactor verification (`./mvnw verify`) at major phase completion or when shared components (such as `common` or parent `pom.xml`) change.
- **Clean verify:** Reserve `./mvnw clean verify` for major milestones, release validation, or suspected stale build artifacts.
- **No redundant runs:** Do not repeatedly execute unchanged test suites without a technical reason.
- **No shortcuts on rigor:** Never skip, weaken, or disable required tests to save time.
- **Transparent reporting:** Always report the exact commands executed and their actual results.

---

## 5. Teaching Rules

- **Why Before How:** Explain the architectural or engineering *why* before showing code or commands.
- **End-of-Task Recap:** After every completed task, include a **"What to learn"** section containing:
  1. **3 key concepts** introduced or reinforced by the task (briefly explained).
  2. **1 check-for-understanding question** for the user to answer.

---

## 6. Definition of Done

A task is **not** done until all of the following are true:

1. **Compiles cleanly** (`./mvnw clean compile` passes with zero errors).
2. **All tests pass** — both unit tests and Testcontainers integration tests are green (`./mvnw test` / `./mvnw verify`).
3. **No `TODO`s left** in committed code.
4. **Docs updated** (README, architecture notes, or plan status as relevant).
5. **Metrics exposed** via Spring Boot Actuator + Micrometer (`/actuator/health`, `/actuator/prometheus` or `/actuator/metrics`) for any service touched.
