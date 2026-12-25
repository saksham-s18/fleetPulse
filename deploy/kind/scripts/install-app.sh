#!/usr/bin/env bash
# helm upgrade --install FleetPulse into the Kind cluster.
#   WITH_KEDA=1                  render the KEDA ScaledObjects (KEDA must be installed)
#   ENABLE_RETENTION_WORKER=1    deploy the retention worker (only if the module exists;
#                                RETENTION_ENABLED stays false unless set explicitly)
#   EXTRA_HELM_ARGS="..."        appended to the helm command
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${HELM}" "${KUBECTL}" "${KIND}" "${DOCKER}"
require_cluster

TAG="$(image_tag)"
WEB_TAG="$(image_tag "${WEB_IMAGE_REPOSITORY}")"
args=(
  upgrade --install "${RELEASE}" "${CHART_DIR}"
  --namespace "${NAMESPACE}" --create-namespace
  -f "${KIND_DIR}/values-kind.yaml"
  --set "image.repository=${IMAGE_REPOSITORY}" --set "image.tag=${TAG}"
  --set "web.image.repository=${WEB_IMAGE_REPOSITORY}" --set "web.image.tag=${WEB_TAG}"
  --wait --timeout 10m
)

k -n "${NAMESPACE}" get secret fleetpulse-secrets >/dev/null 2>&1 \
  || die "Secret ${NAMESPACE}/fleetpulse-secrets missing (run create-dev-secret.sh)"

if [[ "${WITH_KEDA:-0}" == "1" ]]; then
  k get crd scaledobjects.keda.sh >/dev/null 2>&1 || die "KEDA CRDs missing (run install-keda.sh)"
  args+=(--set keda.enabled=true)
fi

if [[ "${ENABLE_RETENTION_WORKER:-0}" == "1" ]]; then
  if [[ -f "${REPO_ROOT}/app/workers/retention_worker.py" ]]; then
    # Deploys the worker only. Deleting data (RETENTION_ENABLED) stays an
    # explicit choice: EXTRA_HELM_ARGS="--set retention.enabled=true".
    args+=(--set retentionWorker.enabled=true)
  else
    warn "app/workers/retention_worker.py does not exist; retention worker stays disabled"
  fi
fi

# shellcheck disable=SC2206
[[ -n "${EXTRA_HELM_ARGS:-}" ]] && args+=(${EXTRA_HELM_ARGS})

log "helm ${args[*]}"
h "${args[@]}"
k -n "${NAMESPACE}" get deploy,pods,svc
