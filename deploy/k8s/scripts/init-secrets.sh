#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
ENV_FILE="${ENV_FILE:-${REPO_ROOT}/.env}"
CLUSTER_NAME="${CLUSTER_NAME:-flashcart-local}"
EXPECTED_CONTEXT="kind-${CLUSTER_NAME}"
NAMESPACE="flashcart"

CURRENT_CONTEXT="$(kubectl config current-context 2>/dev/null || true)"
if [[ "$CURRENT_CONTEXT" != "$EXPECTED_CONTEXT" ]]; then
  echo "ERROR: kubectl context is '${CURRENT_CONTEXT}', expected '${EXPECTED_CONTEXT}'." >&2
  exit 1
fi

if [[ ! -f "$ENV_FILE" ]]; then
  echo "ERROR: Missing ${ENV_FILE}. Copy .env.example to .env first." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -

kubectl create secret generic flashcart-secrets \
  -n "$NAMESPACE" \
  --from-literal="POSTGRES_USER=${POSTGRES_USER:-flashcart}" \
  --from-literal="POSTGRES_PASSWORD=${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required in .env}" \
  --from-literal="CATALOG_DB_PASSWORD=${CATALOG_DB_PASSWORD:?CATALOG_DB_PASSWORD is required in .env}" \
  --from-literal="INVENTORY_DB_PASSWORD=${INVENTORY_DB_PASSWORD:?INVENTORY_DB_PASSWORD is required in .env}" \
  --from-literal="ORDER_DB_PASSWORD=${ORDER_DB_PASSWORD:?ORDER_DB_PASSWORD is required in .env}" \
  --from-literal="PAYMENT_DB_PASSWORD=${PAYMENT_DB_PASSWORD:?PAYMENT_DB_PASSWORD is required in .env}" \
  --from-literal="CATALOG_INTERNAL_TOKEN=${CATALOG_INTERNAL_TOKEN:-flashcart-local-internal-token}" \
  --from-literal="SEARCH_ADMIN_TOKEN=${SEARCH_ADMIN_TOKEN:-flashcart-local-search-admin}" \
  --from-literal="ORDER_ADMIN_TOKEN=${ORDER_ADMIN_TOKEN:-flashcart-local-order-admin}" \
  --from-literal="PAYMENT_SIM_ADMIN_TOKEN=${PAYMENT_SIM_ADMIN_TOKEN:-flashcart-local-sim-admin}" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "Secret flashcart-secrets synced in namespace '${NAMESPACE}' (context: ${EXPECTED_CONTEXT})."
