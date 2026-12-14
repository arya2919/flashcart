# Phase 0 — Local Development Infrastructure (`p0-local-infra`)

## Why This Setup

Before writing any service business logic, we need a realistic local replica of FlashCart's backing infrastructure—PostgreSQL (4 isolated databases), Redis, Kafka (KRaft), and Elasticsearch—running natively on Apple Silicon (`linux/arm64`). Isolating all 4 PostgreSQL databases with non-superuser roles enforces our `AGENTS.md` **Database per Service** rule at the database engine level, while binding every port to `127.0.0.1` and keeping secrets in a gitignored `.env` keeps local development safe and reproducible.

---

## 1. Planned Files (7 files)

1. `infra/docker-compose.yml` — All infrastructure services, explicit health checks (with `start_period`/`timeout`/`retries`), dependency readiness, named volumes, memory limits, and shared `flashcart-net` bridge network.
2. `infra/postgres/01-init-databases.sh` — Mounted at `/docker-entrypoint-initdb.d/01-init-databases.sh:ro`. Safely reads credentials from environment variables and invokes `psql -v ON_ERROR_STOP=1` passing them as `psql -v` variables to `/etc/flashcart/postgres/init.sql`.
3. `infra/postgres/init.sql` — Mounted **outside** `/docker-entrypoint-initdb.d/` (at `/etc/flashcart/postgres/init.sql:ro`) so it executes **exactly once** via `01-init-databases.sh`. Uses safe PostgreSQL `format(%I / %L)` quoting to create the 4 databases (`catalog_db`, `inventory_db`, `order_db`, `payment_db`) and 4 non-superuser `LOGIN` roles (`catalog_user`, `inventory_user`, `order_user`, `payment_user`), revokes `PUBLIC` access, and enforces cross-database isolation. No business schemas or tables (Flyway manages those later).
4. `.env.example` — Committed template with non-secret local dev defaults and placeholder credentials.
5. `.gitignore` *(update)* — Add `.env` so local credentials are never committed.
6. `Makefile` — Root targets (`up`, `up-kibana`, `down`, `reset`, `logs`, `ps`) sharing a single `COMPOSE` command with pinned project name (`flashcart`), compose file (`infra/docker-compose.yml`), and env file (`.env`). `down` includes `--profile observability` to stop optional Kibana cleanly; `reset` requires explicit `yes` confirmation before `down --profile observability -v`.
7. `docs/local-setup.md` — Developer guide covering prerequisites, `.env` setup, port map, first-start-only PostgreSQL initialization, local security limitations, Redis ephemeral state warning, optional Kibana profile, and verification commands.

*(Note: `.env` will be created locally from `.env.example` during implementation/verification and ignored by git.)*

---

## 2. Pinned Image Versions (`linux/arm64` Native)

All versions stay within the approved major versions and use current security-patched releases. Major-version upgrades (Redis 8, Kafka 4, Elasticsearch/Kibana 9) are not adopted without explicit approval. Registry manifests and pulled images will be verified for `linux/arm64` during implementation.

| Service | Image & Pinned Tag | Architecture | Persistence |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16** | `postgres:16.16-alpine` | `linux/arm64` | Named volume `postgres_data` (`/var/lib/postgresql/data`) |
| **Redis 7** | `redis:7.4.2-alpine` | `linux/arm64` | **Disabled** (`--save "" --appendonly no`) |
| **Kafka (KRaft)** | `apache/kafka:3.9.2` | `linux/arm64` | Named volume `kafka_data` (`/var/lib/kafka/data`) |
| **Kafka UI (Kafbat)** | `ghcr.io/kafbat/kafka-ui:v1.1.0` | `linux/arm64` | Stateless |
| **Elasticsearch 8** | `docker.elastic.co/elasticsearch/elasticsearch:8.17.11` | `linux/arm64` | Named volume `elasticsearch_data` (`/usr/share/elasticsearch/data`) |
| **Kibana 8** *(optional)* | `docker.elastic.co/kibana/kibana:8.17.11` | `linux/arm64` | Stateless (`profiles: ["observability"]`) |

---

## 3. Port Map & Conflict Check

A host port scan (`lsof`) showed a native macOS PostgreSQL instance is already listening on `127.0.0.1:5432`. Ports `8080`–`8086` are reserved for the 7 FlashCart Spring Boot services. All published ports bind strictly to `127.0.0.1`:

| Service | Host Binding | Container Port | Notes |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16** | `127.0.0.1:${POSTGRES_PORT:-5433}` | `5432` | Uses `5433` on host to avoid conflict with local macOS Postgres (`5432`) |
| **Redis 7** | `127.0.0.1:${REDIS_PORT:-6379}` | `6379` | No conflict |
| **Kafka (Host)** | `127.0.0.1:${KAFKA_EXTERNAL_PORT:-9094}` | `9094` | `EXTERNAL://127.0.0.1:9094` for host clients; `INTERNAL://kafka:9092` for containers |
| **Kafka UI** | `127.0.0.1:${KAFKA_UI_PORT:-8090}` | `8080` | Uses `8090` on host to avoid `8080`–`8086` service ports |
| **Elasticsearch 8** | `127.0.0.1:${ELASTICSEARCH_PORT:-9200}` | `9200` | No conflict |
| **Kibana 8** | `127.0.0.1:${KIBANA_PORT:-5601}` | `5601` | Only started with `--profile observability` (`make up-kibana`) |

---

## 4. Service Configuration, Health Checks & Security Decisions

- **PostgreSQL 16:**
  - Single container, 4 isolated databases (`catalog_db`, `inventory_db`, `order_db`, `payment_db`) and 4 non-superuser `LOGIN` roles (`catalog_user`, `inventory_user`, `order_user`, `payment_user`).
  - `init.sql` mounted at `/etc/flashcart/postgres/init.sql:ro` (outside `/docker-entrypoint-initdb.d/`) and invoked once by `01-init-databases.sh` with `psql -v ON_ERROR_STOP=1` and safe `format(%I / %L)` quoting.
  - `REVOKE ALL ON DATABASE <db> FROM PUBLIC` on all 4 databases and `postgres`; each role gets `CONNECT` + `ALL` **only** on its own database and owns its `public` schema (for Flyway).
  - Health check (TCP): `pg_isready -h 127.0.0.1 -p 5432 -U "$$POSTGRES_USER" -d postgres` (`interval: 10s`, `timeout: 5s`, `retries: 5`, `start_period: 15s`).
- **Redis 7:**
  - Command: `redis-server --save "" --appendonly no` (RDB and AOF disabled for local dev; cart-state loss on restart documented in `docs/local-setup.md`).
  - Health check: `redis-cli ping` (`interval: 10s`, `timeout: 3s`, `retries: 5`, `start_period: 5s`).
- **Kafka (KRaft, No ZooKeeper):**
  - Complete KRaft configuration:
    - `KAFKA_NODE_ID=1`
    - `KAFKA_PROCESS_ROLES=broker,controller`
    - `CLUSTER_ID=${KAFKA_CLUSTER_ID}` (stable cluster identity in `.env`)
    - `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093`
    - `KAFKA_LISTENERS=INTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,EXTERNAL://0.0.0.0:9094`
    - `KAFKA_ADVERTISED_LISTENERS=INTERNAL://kafka:9092,EXTERNAL://127.0.0.1:${KAFKA_EXTERNAL_PORT:-9094}`
    - `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT`
    - `KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL`
    - `KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER`
    - `KAFKA_LOG_DIRS=/var/lib/kafka/data/logs`
    - `KAFKA_METADATA_LOG_DIR=/var/lib/kafka/data/metadata`
    - Single-broker replication: `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1`, `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1`, `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1`, `KAFKA_DEFAULT_REPLICATION_FACTOR=1`, `KAFKA_MIN_INSYNC_REPLICAS=1`
  - Named volume `kafka_data` mounted at `/var/lib/kafka/data` (permissions aligned with `apache/kafka` non-root `appuser` UID `1000`).
  - Health check: `/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092` (`interval: 15s`, `timeout: 10s`, `retries: 6`, `start_period: 30s`).
- **Kafka UI (Kafbat):**
  - Connects to `kafka:9092` (`DYNAMIC_CONFIG_ENABLED=true`, `KAFKA_CLUSTERS_0_NAME=flashcart-local`, `KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka:9092`).
  - `depends_on: kafka (condition: service_healthy)`.
  - Health check: `wget --spider -q http://127.0.0.1:8080/actuator/health` (`interval: 15s`, `timeout: 5s`, `retries: 6`, `start_period: 30s`; verify `wget` exists in image during implementation).
- **Elasticsearch 8:**
  - `discovery.type=single-node`, `xpack.security.enabled=false` *(local development only; documented in `docs/local-setup.md`)*.
  - `ES_JAVA_OPTS=-Xms512m -Xmx512m`.
  - Health check: `curl -sf http://127.0.0.1:9200/_cluster/health | grep -qE '"status":"(green|yellow)"'` (`interval: 15s`, `timeout: 10s`, `retries: 8`, `start_period: 40s`).
- **Kibana 8 (Optional Profile `observability`):**
  - `ELASTICSEARCH_HOSTS=http://elasticsearch:9200`.
  - `depends_on: elasticsearch (condition: service_healthy)`.
  - Health check: `curl -sf http://127.0.0.1:5601/api/status` (`interval: 15s`, `timeout: 10s`, `retries: 10`, `start_period: 60s`).
- **Secret Hygiene:**
  - `.env` is gitignored; `.env.example` contains placeholder dev credentials only.
  - Verification commands and reports will never echo or log raw passwords.

---

## 5. Host RAM & Container Memory Limits

- **Host Physical RAM:** **16 GB** (`17,179,869,184` bytes, verified via `sysctl -n hw.memsize`).
- **Docker Desktop RAM:** Docker daemon is currently stopped; we will verify `docker info --format '{{.MemTotal}}'` once started (recommended: **6–8 GB** on a 16 GB machine so macOS + IDE + 7 Java services have comfortable headroom).

| Container | JVM / App Heap | Container `mem_limit` |
| :--- | :--- | :--- |
| `postgres` | Default | `512m` |
| `redis` | Default | `256m` |
| `kafka` | `-Xms256m -Xmx512m` | `1024m` |
| `kafka-ui` | Default | `512m` |
| `elasticsearch` | `-Xms512m -Xmx512m` | `1536m` |
| `kibana` *(optional)* | Default | `1024m` |
| **Total (default stack)** | — | **~3.8 GB** (~4.8 GB with Kibana) |

---

## 6. Verification Plan & Commands

1. **Validate Compose config:**
   ```bash
   docker compose -p flashcart --env-file .env -f infra/docker-compose.yml config -q
   ```
2. **Verify ARM64 registry manifests & pulled images:**
   ```bash
   docker manifest inspect <image> # confirm linux/arm64 platform entry
   docker image inspect --format '{{.RepoTags}} -> {{.Os}}/{{.Architecture}}' <images...>
   ```
3. **Start default stack, check Docker RAM, health & resource usage:**
   ```bash
   docker info --format '{{.MemTotal}}'
   make up
   make ps
   docker stats --no-stream
   ```
4. **Verify PostgreSQL (16 permission combinations + non-superuser + own-DB schema creation):**
   - Test all **16** `(user, database)` pairs: **4 allowed** (`catalog_user→catalog_db`, `inventory_user→inventory_db`, `order_user→order_db`, `payment_user→payment_db`), **12 denied** (`permission denied for database`).
   - Confirm `rolsuper = f` for all 4 roles.
   - Confirm each user can `CREATE SCHEMA` / `DROP SCHEMA` (or create/drop a temporary table) inside its own database.
5. **Verify Redis:**
   - `PING` → `PONG`, `SET flashcart:test ok` → `OK`, `GET flashcart:test` → `ok`.
6. **Verify Kafka (internal + host listeners with real Kafka client message operations):**
   - Create `p0-verify-topic`, produce & consume a message via `INTERNAL` (`kafka:9092`), and produce & consume a message via `EXTERNAL` (`127.0.0.1:9094`) using actual Kafka clients.
7. **Verify Kafka UI:**
   - `curl -sf http://127.0.0.1:8090/actuator/health` and `curl -sf http://127.0.0.1:8090/api/clusters` confirming `flashcart-local` is online.
8. **Verify Elasticsearch:**
   - Create index `p0-verify-idx`, index a document (`?refresh=true`), and query via `_search`.
9. **Verify optional Kibana separately:**
   - `make up-kibana`, verify Kibana health and `GET http://127.0.0.1:5601/api/status`, then `make down` confirms Kibana stops cleanly too.
10. **Verify persistence across container recreation (`make down && make up`):**
    - Confirm PostgreSQL test row, **persisted Kafka messages** (consumed from beginning), and Elasticsearch document survive container recreation, while the Redis key is lost.
    - Clean up temporary verification data afterward without resetting volumes.
11. **Re-verify Phase 0 Maven skeleton:**
    ```bash
    ./mvnw clean verify
    ```
