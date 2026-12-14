# Phase 17 — Container Registry (GHCR) & CI/CD Publishing Plan (`docs/plans/p17-container-registry.md`)

**Status:** Proposed (Awaiting Approval)  
**Target Registry:** GitHub Container Registry (`ghcr.io/<github-owner>/flashcart-<service>`)  
**Target Architecture:** `linux/arm64` native (matching Hetzner `CAX21` / Oracle Ampere A1 / Apple Silicon); opt-in `linux/amd64` only when explicitly requested via workflow input.  
**Scope:** Planning only — image naming, immutable commit tags & digest recording, affected-module detection, GitHub Actions workflow design, BuildKit caching, security & least-privilege controls, and `.dockerignore` hygiene. **No workflow files created, no images built/pushed, and no Git operations executed in this step.**

---

## 1. Why Immutable Tags, Digest Recording & Affected-Service Builds Matter

Deploying mutable tags like `:latest` or `:dev` to a public Kubernetes cluster makes rollbacks non-deterministic and hides which exact commit is running in production. Similarly, rebuilding all 8 images (7 Java 21 Spring Boot services + React SPA) on every documentation or single-service change wastes CI minutes and triggers unnecessary rolling restarts.

Our GHCR publishing pipeline solves both:
1. **Reuses all 8 existing Dockerfiles** unchanged (`api-gateway`, `catalog-service`, `search-service`, `cart-service`, `inventory-service`, `order-service`, `payment-service`, `frontend`).
2. **Builds natively on `linux/arm64`** (`ubuntu-24.04-arm` GitHub-hosted runner — zero QEMU emulation overhead for ARM64 cloud VMs).
3. **Detects affected services deterministically** so only modified services (or dependents of `common` / `outbox-starter` / `messaging-starter` / parent `pom.xml`) are verified, built, and published.
4. **Publishes immutable commit tags (`sha-<12chars>`) and records exact `@sha256:...` digests** into a machine-readable release manifest artifact (`image-digests.json`) + GitHub Job Summary for deterministic Kustomize updates and rollbacks.

---

## 2. Image Inventory & Existing Dockerfile Reuse

| # | Service | Existing Dockerfile | Build Context | GHCR Image Name | Shared Module Dependencies |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | `api-gateway` | `api-gateway/Dockerfile` | `.` | `ghcr.io/<owner>/flashcart-api-gateway` | `pom.xml`, `common` |
| 2 | `catalog-service` | `catalog-service/Dockerfile` | `.` | `ghcr.io/<owner>/flashcart-catalog-service` | `pom.xml`, `common`, `outbox-starter` |
| 3 | `search-service` | `search-service/Dockerfile` | `.` | `ghcr.io/<owner>/flashcart-search-service` | `pom.xml`, `common`, `messaging-starter` |
| 4 | `cart-service` | `cart-service/Dockerfile` | `.` | `ghcr.io/<owner>/flashcart-cart-service` | `pom.xml`, `common` |
| 5 | `inventory-service` | `inventory-service/Dockerfile` | `.` | `ghcr.io/<owner>/flashcart-inventory-service` | `pom.xml`, `common`, `outbox-starter`, `messaging-starter` |
| 6 | `order-service` | `order-service/Dockerfile` | `.` | `ghcr.io/<owner>/flashcart-order-service` | `pom.xml`, `common`, `outbox-starter`, `messaging-starter` |
| 7 | `payment-service` | `payment-service/Dockerfile` | `.` | `ghcr.io/<owner>/flashcart-payment-service` | `pom.xml`, `common`, `outbox-starter`, `messaging-starter` |
| 8 | `frontend` | `frontend/Dockerfile` | `frontend` | `ghcr.io/<owner>/flashcart-frontend` | `frontend/**` only |

*All 7 backend Dockerfiles already use `# syntax=docker/dockerfile:1.7`, pinned `eclipse-temurin:21.0.6_7`, BuildKit Maven cache mounts (`--mount=type=cache,id=flashcart-m2`), Spring Boot `jarmode=tools` layered extraction, and non-root `USER 10001:10001`. `frontend/Dockerfile` already uses pinned `node:22.14.0-alpine` -> `nginxinc/nginx-unprivileged:1.27.4-alpine` (`USER 101`) with `ENV VITE_API_BASE_URL=""`.*

### `.dockerignore` Hygiene Audit Finding
- Root [.dockerignore](file:///Users/arya/Desktop/FlashKart/.dockerignore) already excludes `.git`, `.env`, `.env.*`, `**/target`, `docs`, `infra`, `tools`.
- **Small hygiene improvement planned:** Add `frontend`, `deploy`, `.github`, `*kubeconfig*`, `*.pem`, `*.key`, `*.p12`, `*.jks` to root `.dockerignore` so `frontend/node_modules` and Kubernetes manifests/templates never enter backend Docker build contexts.

---

## 3. Tagging, OCI Labels & Digest Recording Strategy

1. **Immutable Commit Tag (Always):** `sha-<12-char-commit-sha>` (e.g., `ghcr.io/<owner>/flashcart-order-service:sha-a1b2c3d4e5f6`).
2. **Semantic Release Tag (On `v*` Git tags only):** `v1.0.0` (e.g., `ghcr.io/<owner>/flashcart-order-service:v1.0.0`).
3. **No `:latest` in Kubernetes Manifests:** `deploy/k8s/overlays/cloud/kustomization.yaml` will always pin immutable `newTag: sha-<12chars>` and/or `digest: sha256:...`.
4. **Standard OCI Labels (via `docker/metadata-action`):**
   - `org.opencontainers.image.source=https://github.com/<owner>/<repo>` (links packages automatically to the repository in GHCR)
   - `org.opencontainers.image.revision=<full-sha>`
   - `org.opencontainers.image.created=<RFC3339>`
   - `org.opencontainers.image.licenses=MIT`
5. **Digest Recording:**
   - Each matrix build job exports `steps.build.outputs.digest` (`sha256:...`).
   - A final `record-digests` job aggregates all built services into a JSON manifest (`image-digests-<sha>.json`) uploaded as a workflow artifact and rendered as a Markdown table in `$GITHUB_STEP_SUMMARY` with ready-to-paste `kustomize edit set image` commands.

---

## 4. Affected-Service Detection (Zero Redundant Builds)

A lightweight, zero-third-party-action `detect-changes` job inspects `git diff --name-only <base>...<head>` (or selects all 8 services on `v*` release tags / manual `workflow_dispatch` with `services: all`):

| Changed Path | Verification Triggered | Images Built & Published |
| :--- | :--- | :--- |
| `docs/**`, `README.md`, `*.md` | None (docs-only fast pass) | **0 images** |
| `frontend/**` | `npm run typecheck && npm test && npm run build` | `frontend` only |
| `<service>/**` (e.g. `cart-service/**`) | `./mvnw -pl <service> -am test` (or `verify`) | `<service>` only |
| `outbox-starter/**` | `./mvnw -pl outbox-starter,catalog-service,inventory-service,order-service,payment-service -am test` | `catalog`, `inventory`, `order`, `payment` |
| `messaging-starter/**` | `./mvnw -pl messaging-starter,search-service,inventory-service,order-service,payment-service -am test` | `search`, `inventory`, `order`, `payment` |
| `common/**` or root `pom.xml` | Full Maven backend verification (`./mvnw verify`) | All 7 backend services (skips `frontend`) |

---

## 5. GitHub Actions Workflows Design

### Workflow 1: `.github/workflows/ci-verify.yml` (Pull Requests & Feature Branches)
- **Triggers:** `pull_request` (branches `main`), `workflow_dispatch`.
- **Permissions (Least Privilege):**
  ```yaml
  permissions:
    contents: read
  ```
- **Jobs:**
  1. `detect-changes` (`ubuntu-latest`): outputs JSON matrices for affected backend modules and boolean `frontend_changed`.
  2. `verify-backend` (`ubuntu-24.04-arm`, runs only if backend changed): sets up Temurin Java 21 with Maven cache, runs focused `./mvnw -pl <affected> -am test` (and full `verify` when shared modules change).
  3. `verify-frontend` (`ubuntu-24.04-arm`, runs only if `frontend/**` changed): `npm ci`, `npm run typecheck`, `npm test`, `npm run build`.
  4. `secret-hygiene-check` (`ubuntu-latest`): scans diff/tree to ensure no `.env`, private keys, kubeconfig, or real tokens were introduced.

### Workflow 2: `.github/workflows/publish-images.yml` (GHCR Publishing)
- **Triggers:**
  - `push` to `main` (publishes **only** affected images with `sha-<12chars>`).
  - `push` of tags `v*` (publishes all 8 images with both `vX.Y.Z` and `sha-<12chars>`).
  - `workflow_dispatch` with inputs:
    - `services`: `affected` / `all` / comma-separated list (e.g. `frontend,api-gateway`)
    - `platforms`: default `linux/arm64` (optional `linux/arm64,linux/amd64` only if explicitly needed)
- **Concurrency:** `group: publish-images-${{ github.ref }}`, `cancel-in-progress: false` (never cancel in-flight registry pushes mid-manifest).
- **Permissions (Least Privilege — Scoped Per Job):**
  - Top-level: `permissions: {}` (deny all by default!)
  - `detect-changes` & `verify-*`: `contents: read`
  - `build-and-push`: `contents: read`, `packages: write`, `id-token: write`, `attestations: write` (enables SLSA build provenance attestation via `actions/attest-build-provenance`)
- **Authentication:** Short-lived `${{ secrets.GITHUB_TOKEN }}` against `ghcr.io` via `docker/login-action` (`logout: true`). Zero static PATs!
- **BuildKit Caching:**
  - `docker/setup-buildx-action` on native **`ubuntu-24.04-arm`** runners (fast native ARM64 builds, no QEMU needed unless `linux/amd64` is explicitly selected).
  - `cache-from: type=gha,scope=${{ matrix.service }}` and `cache-to: type=gha,mode=max,scope=${{ matrix.service }}` — caches both Docker layers and the `--mount=type=cache,id=flashcart-m2` Maven repository.
- **No-Secrets-in-Image Gate:**
  - Before `docker/build-push-action`, verifies `.dockerignore` excludes `.env*`, `*kubeconfig*`, `*.pem`, `*.key`, and fails if any `Dockerfile` contains hardcoded `PASSWORD=`, `TOKEN=`, or `SECRET=` values.
  - Passes zero secret build-args (`--build-arg` never used for credentials).
- **Pinned Third-Party Actions (Full 40-Char Commit SHAs):**
  All actions will be pinned to immutable 40-char commit SHAs (verified against official upstream releases during implementation), with `# vX.Y.Z` comments for readability and `persist-credentials: false` on `actions/checkout`:
  - `actions/checkout@<40-char-sha>` (`persist-credentials: false`)
  - `actions/setup-java@<40-char-sha>`
  - `actions/setup-node@<40-char-sha>`
  - `docker/setup-buildx-action@<40-char-sha>`
  - `docker/login-action@<40-char-sha>`
  - `docker/metadata-action@<40-char-sha>`
  - `docker/build-push-action@<40-char-sha>`
  - `actions/upload-artifact@<40-char-sha>`
  - `actions/download-artifact@<40-char-sha>`
  - `actions/attest-build-provenance@<40-char-sha>`

---

## 6. Local Fallback Helper Script (Optional Manual Publish)

For initial bootstrap or debugging before pushing a tag, we will also provide `deploy/k8s/scripts/publish-ghcr.sh`:
- Requires explicit `GHCR_OWNER` and `IMAGE_TAG` (defaults to `sha-$(git rev-parse --short=12 HEAD)`).
- Supports targeted service lists (`./deploy/k8s/scripts/publish-ghcr.sh frontend api-gateway`) to avoid rebuilding unchanged services.
- Uses `docker buildx build --platform linux/arm64 --push --iidfile` and writes `deploy/k8s/overlays/cloud/image-digests.lock` (non-secret digest record).
- Never accepts credentials as CLI arguments (reads from `docker login ghcr.io` credential helper).

---

## 7. Planned File Changes (Upon Approval)

| File | Purpose |
| :--- | :--- |
| `.dockerignore` | Add `frontend`, `deploy`, `.github`, `*kubeconfig*`, `*.pem`, `*.key`, `*.p12`, `*.jks` exclusions for backend build contexts. |
| `.github/workflows/ci-verify.yml` | Focused PR verification (affected Maven modules, frontend Vitest/tsc/build, secret-hygiene gate). |
| `.github/workflows/publish-images.yml` | Affected-service `linux/arm64` GHCR build & publish with BuildKit GHA cache, immutable `sha-<12>` / `v*` tags, provenance attestation, and digest recording. |
| `deploy/k8s/scripts/publish-ghcr.sh` | Guarded local BuildKit `linux/arm64` publish helper recording digests. |
| `docs/containerization.md` | Document GHCR workflow, tag/digest policy, and opt-in `linux/amd64` usage. |

---

## 8. Acceptance Criteria

1. All GitHub Actions workflows pass YAML syntax & `actionlint` / schema validation with every action pinned to a full 40-char commit SHA and `permissions: {}` default-deny at top level.
2. Changing a single service (e.g. `frontend/`) triggers build & publish for **only** that service (1/8); changing `docs/` triggers **0/8** image builds; changing `outbox-starter/` triggers only the 4 outbox services.
3. All 8 images build cleanly for `linux/arm64` from existing Dockerfiles without embedding any `.env`, secrets, or credentials, and every published image's immutable tag + `@sha256:...` digest is recorded in the job summary and artifact.
4. Existing local `make images` and `kind-flashcart-local` workflows remain 100% unchanged.
