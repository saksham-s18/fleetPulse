#!/usr/bin/env bash
# Create the `fleetpulse` Kind cluster (idempotent).
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${KIND}" "${KUBECTL}" "${DOCKER}"

if cluster_exists; then
  log "Kind cluster '${CLUSTER_NAME}' already exists"
else
  log "Creating Kind cluster '${CLUSTER_NAME}'"
  "${KIND}" create cluster --name "${CLUSTER_NAME}" --config "${KIND_DIR}/kind-config.yaml" --wait 120s
fi

k cluster-info
k wait --for=condition=Ready nodes --all --timeout=120s
