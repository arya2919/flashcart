# FlashCart Containerization Guide (`docs/containerization.md`)

All 7 FlashCart microservices are packaged as multi-stage, layered, non-root `linux/arm64` container images using BuildKit and Spring Boot 3.5 `jarmode=tools`.

---

## 1. Local Build Commands (`linux/arm64`)

### Build All 7 Service Images
```bash
make images
# Custom reproducible tag:
make images IMAGE_TAG=v0.12.0
```

### Targeted Single-Service Rebuild
```bash
make image SERVICE=order-service
```

---

## 2. Image Design Highlights

- **Version-pinned base images:**
  - Builder: `eclipse-temurin:21.0.6_7-jdk-jammy`
  - Runtime: `eclipse-temurin:21.0.6_7-jre-alpine`
- **BuildKit Maven cache:** `--mount=type=cache,id=flashcart-m2,target=/root/.m2/repository` shares downloaded artifacts across all 7 services and across incremental rebuilds.
- **Spring Boot layered extraction:** `java -Djarmode=tools -jar <service>.jar extract --layers --launcher` separates `dependencies/`, `spring-boot-loader/`, `snapshot-dependencies/`, and `application/` so source-only edits reuse the large `dependencies/` layer.
- **Security & Runtime:** Non-root `USER 10001:10001`, exec-form `ENTRYPOINT` (`JarLauncher`) for clean `SIGTERM` handling, `-XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError`, built-in `/actuator/health` `HEALTHCHECK`, and strict `.dockerignore` excluding `.env` and local artifacts.

---

## 3. Future `linux/amd64` & Multi-Platform AWS EKS / ECR Builds

Local development targets native Apple Silicon (`linux/arm64`). For AWS deployment:

### Option A — AWS Graviton (`arm64`) EKS Nodes (Recommended)
Graviton nodes run the exact `linux/arm64` images natively with no cross-architecture emulation overhead:
```bash
docker buildx build \
  --platform linux/arm64 \
  --push \
  -t <aws-account>.dkr.ecr.<region>.amazonaws.com/flashcart/order-service:<git-sha> \
  -f order-service/Dockerfile .
```

### Option B — Multi-Platform (`linux/amd64,linux/arm64`) for x86_64 or Mixed Clusters
Create a `docker-container` Buildx builder once (`docker buildx create --name flashcart-builder --use`) and publish multi-arch manifests to ECR:
```bash
docker buildx build \
  --platform linux/amd64,linux/arm64 \
  --cache-from type=registry,ref=<aws-account>.dkr.ecr.<region>.amazonaws.com/flashcart/buildcache:order-service \
  --cache-to type=registry,ref=<aws-account>.dkr.ecr.<region>.amazonaws.com/flashcart/buildcache:order-service,mode=max \
  --push \
  -t <aws-account>.dkr.ecr.<region>.amazonaws.com/flashcart/order-service:<git-sha> \
  -f order-service/Dockerfile .
```
- Always tag release images with an immutable Git commit SHA (`<git-sha>`) rather than `:latest`.
- Inject all database passwords, admin tokens, and service URLs at runtime via Kubernetes `ConfigMap` / `Secret` (never bake secrets into image layers).
