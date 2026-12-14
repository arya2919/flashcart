# FlashCart Local Infrastructure Setup

This guide explains how to run FlashCart's local backing services (PostgreSQL 16, Redis 7, Kafka KRaft, Kafka UI, Elasticsearch 8, and optional Kibana 8) natively on Apple Silicon (`linux/arm64`).

---

## 1. Prerequisites

- **Docker Desktop** running with at least **6–8 GB RAM** allocated (on a 16 GB MacBook M4, 6–8 GB leaves comfortable headroom for macOS, your IDE, and the 7 Spring Boot services).
- **Local `.env` file** created from `.env.example` (`.env` is gitignored and must never be committed):

```bash
cp .env.example .env
```

---

## 2. Commands (`Makefile`)

| Command | Behavior |
| :--- | :--- |
| `make up` | Starts PostgreSQL, Redis, Kafka, Kafka UI, and Elasticsearch and waits until all health checks pass. |
| `make up-kibana` | Starts the default stack **plus** optional Kibana (`observability` profile) and waits for health checks. |
| `make down` | Stops and removes containers (including Kibana if running) **without** deleting named volumes. |
| `make reset` | **Destructive:** prompts for explicit `yes` confirmation, then stops containers and deletes all volumes. |
| `make ps` | Shows container status and health checks. |
| `make logs` | Follows logs for all running infrastructure containers. |

---

## 3. Port Map (Loopback Only: `127.0.0.1`)

All published ports bind strictly to `127.0.0.1` so they are never exposed to the local network.

| Service | Host Address | Notes |
| :--- | :--- | :--- |
| **PostgreSQL 16** | `127.0.0.1:5436` | Uses `5436` on host to avoid conflicting with native macOS PostgreSQL (`5432`) and other local Postgres containers (`5433`–`5435`). |
| **Redis 7** | `127.0.0.1:6381` | Ephemeral cache (uses `6381` on host to avoid conflicting with other local Redis containers on `6379`–`6380`; see below). |
| **Kafka (Host)** | `127.0.0.1:9094` | External listener for Spring Boot services running on the host. Containers use `kafka:9092`. |
| **Kafka UI (Kafbat)** | `http://127.0.0.1:8090` | Uses `8090` to stay clear of `8080`–`8086` reserved for FlashCart services. |
| **Elasticsearch 8** | `http://127.0.0.1:9200` | Single-node cluster, 512 MB JVM heap. |
| **Kibana 8** *(optional)* | `http://127.0.0.1:5601` | Started only via `make up-kibana`. |

---

## 4. Important Behavioral Notes & Local Security Limitations

- **PostgreSQL First-Start-Only Initialization:** `infra/postgres/01-init-databases.sh` (which invokes `infra/postgres/init.sql`) runs **only once** when the `postgres_data` volume is empty. Changing database usernames or passwords in `.env` after initial creation will not re-run initialization unless you run `make reset`.
- **Database-per-Service Isolation:** Four databases (`catalog_db`, `inventory_db`, `order_db`, `payment_db`) and four non-superuser roles (`catalog_user`, `inventory_user`, `order_user`, `payment_user`) are created with `PUBLIC` access revoked. No business tables are created—Flyway handles migrations per service.
- **Redis Ephemeral State (Data Loss on Restart):** Redis runs with `--save "" --appendonly no` (both RDB and AOF disabled) for fast local development. **All cart state stored in Redis is lost whenever the Redis container restarts.**
- **Local Security Limitations (Dev Only):**
  - Elasticsearch runs with `xpack.security.enabled=false` (no TLS or auth) for local convenience.
  - Kafka uses `PLAINTEXT` listeners without SASL/TLS.
  - All services bind strictly to `127.0.0.1`; never use this Compose configuration in production.
