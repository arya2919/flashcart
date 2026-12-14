#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${CLUSTER_NAME:-flashcart-local}"
IMAGE_PREFIX="${IMAGE_PREFIX:-flashcart}"
IMAGE_TAG="${IMAGE_TAG:-0.0.1-dev}"
SERVICES=(
  api-gateway
  catalog-service
  search-service
  cart-service
  inventory-service
  order-service
  payment-service
  frontend
)

if [[ "$CLUSTER_NAME" != flashcart-* ]]; then
  echo "ERROR: Refusing to load images into non-FlashCart cluster '$CLUSTER_NAME'." >&2
  exit 1
fi

if ! kind get clusters | grep -qx "$CLUSTER_NAME"; then
  echo "ERROR: kind cluster '$CLUSTER_NAME' does not exist." >&2
  exit 1
fi

IMAGES=()
for svc in "${SERVICES[@]}"; do
  img="${IMAGE_PREFIX}/${svc}:${IMAGE_TAG}"
  if ! docker image inspect "$img" >/dev/null 2>&1; then
    echo "ERROR: Required image '$img' not found locally. Build with: make images IMAGE_TAG=${IMAGE_TAG}" >&2
    exit 1
  fi
  IMAGES+=("$img")
done

echo "Loading ${#IMAGES[@]} verified FlashCart images (tag=${IMAGE_TAG}) into kind cluster '${CLUSTER_NAME}'..."
kind load docker-image --name "$CLUSTER_NAME" "${IMAGES[@]}"
echo "Images loaded successfully."
