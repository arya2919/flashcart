#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K8S_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
TOPOLOGY="${TOPOLOGY:-single}"
OVERLAY="${OVERLAY:-local}"
IMAGE_TAG="${IMAGE_TAG:-0.0.1-dev}"

if [[ "$TOPOLOGY" == "3node" ]]; then
  CLUSTER_NAME="flashcart-3node"
  KIND_CONFIG="${K8S_DIR}/kind/kind-3node.yaml"
else
  CLUSTER_NAME="flashcart-local"
  KIND_CONFIG="${K8S_DIR}/kind/kind-single.yaml"
fi

EXPECTED_CONTEXT="kind-${CLUSTER_NAME}"
NAMESPACE="flashcart"

echo "=== FlashCart kind-up (cluster=${CLUSTER_NAME}, overlay=${OVERLAY}, tag=${IMAGE_TAG}) ==="

# 1. Create named kind cluster if not already present (never deletes existing clusters)
if kind get clusters | grep -qx "$CLUSTER_NAME"; then
  echo "Cluster '${CLUSTER_NAME}' already exists — reusing."
else
  kind create cluster --config "$KIND_CONFIG"
fi

kubectl config use-context "$EXPECTED_CONTEXT" >/dev/null
CURRENT_CONTEXT="$(kubectl config current-context)"
if [[ "$CURRENT_CONTEXT" != "$EXPECTED_CONTEXT" ]]; then
  echo "ERROR: Context guard failed (${CURRENT_CONTEXT} != ${EXPECTED_CONTEXT})." >&2
  exit 1
fi

# 2. Install maintained Traefik v3 Ingress Controller and Metrics Server v0.7.2 via Helm
helm repo add traefik https://traefik.github.io/charts >/dev/null 2>&1 || true
helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/ >/dev/null 2>&1 || true
helm repo update >/dev/null

echo "Installing/updating Traefik v3 Ingress Controller..."
helm upgrade --install traefik traefik/traefik \
  --namespace traefik-system --create-namespace \
  --version 34.4.1 \
  -f "${K8S_DIR}/addons/traefik-values.yaml" \
  --wait --timeout 180s

echo "Installing/updating Metrics Server v0.7.2..."
helm upgrade --install metrics-server metrics-server/metrics-server \
  --namespace kube-system \
  --version 3.12.2 \
  -f "${K8S_DIR}/addons/metrics-server-values.yaml" \
  --wait --timeout 180s

# 3. Load only the 7 verified FlashCart application images
CLUSTER_NAME="$CLUSTER_NAME" IMAGE_TAG="$IMAGE_TAG" "${SCRIPT_DIR}/load-images.sh"

# 4. Create namespace & sync Secrets from local .env
CLUSTER_NAME="$CLUSTER_NAME" "${SCRIPT_DIR}/init-secrets.sh"

# 5. Apply Kustomize overlay
echo "Applying Kustomize overlay: deploy/k8s/overlays/${OVERLAY}..."
kubectl apply -k "${K8S_DIR}/overlays/${OVERLAY}"

# 6. Wait for stateful infrastructure first, then application deployments
echo "Waiting for infrastructure pods in namespace '${NAMESPACE}'..."
kubectl rollout status statefulset/postgres -n "$NAMESPACE" --timeout=180s
kubectl rollout status deployment/redis -n "$NAMESPACE" --timeout=120s
kubectl rollout status statefulset/kafka -n "$NAMESPACE" --timeout=240s
kubectl rollout status statefulset/elasticsearch -n "$NAMESPACE" --timeout=240s

echo "Waiting for all 7 FlashCart application Deployments..."
for svc in catalog-service inventory-service payment-service cart-service search-service order-service api-gateway; do
  kubectl rollout status "deployment/${svc}" -n "$NAMESPACE" --timeout=240s
done

echo "=== FlashCart Kubernetes deployment ready in context '${EXPECTED_CONTEXT}' ==="
kubectl get pods,svc,ingress,hpa -n "$NAMESPACE"
