#!/usr/bin/env bash
# Delete ONLY the kind cluster named `fleetpulse` (CLUSTER_NAME).
# Never touches Docker volumes, Docker Compose containers or other clusters.
# The local fleetpulse:* images are kept; remove them yourself if wanted.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${KIND}"

if cluster_exists; then
  log "Deleting kind cluster '${CLUSTER_NAME}'"
  "${KIND}" delete cluster --name "${CLUSTER_NAME}"
else
  echo "kind cluster '${CLUSTER_NAME}' does not exist; nothing to do"
fi
