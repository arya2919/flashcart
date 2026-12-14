#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${CLUSTER_NAME:-flashcart-local}"
CONFIRM="${1:-}"

if [[ "$CLUSTER_NAME" != flashcart-* ]]; then
  echo "ERROR: Guard blocked deletion of non-FlashCart cluster '${CLUSTER_NAME}'." >&2
  exit 1
fi

if ! kind get clusters | grep -qx "$CLUSTER_NAME"; then
  echo "Cluster '${CLUSTER_NAME}' does not exist. Nothing to delete."
  exit 0
fi

if [[ "$CONFIRM" != "--confirm-delete-cluster" ]]; then
  echo "WARNING: This will delete kind cluster '${CLUSTER_NAME}' and its in-cluster local PVCs."
  echo "Docker Compose containers and volumes are NOT touched."
  printf "Type 'yes' to confirm deletion of '%s': " "$CLUSTER_NAME"
  read -r ans
  if [[ "$ans" != "yes" ]]; then
    echo "Cancelled."
    exit 1
  fi
fi

kind delete cluster --name "$CLUSTER_NAME"
echo "Deleted kind cluster '${CLUSTER_NAME}'."
