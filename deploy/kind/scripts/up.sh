#!/usr/bin/env bash
# One command for the whole local Kind environment:
#   cluster -> image -> dependencies -> Secret -> (KEDA) -> FleetPulse -> smoke test
#
#   bash deploy/kind/scripts/up.sh                # without KEDA
#   WITH_KEDA=1 bash deploy/kind/scripts/up.sh    # with KEDA + ScaledObjects
#   SKIP_SMOKE=1 ...                              # skip the smoke test
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

bash "${SCRIPT_DIR}/create-cluster.sh"
bash "${SCRIPT_DIR}/build-load-image.sh"
bash "${SCRIPT_DIR}/install-deps.sh"
bash "${SCRIPT_DIR}/create-dev-secret.sh"
if [[ "${WITH_KEDA:-0}" == "1" ]]; then
  bash "${SCRIPT_DIR}/install-keda.sh"
fi
bash "${SCRIPT_DIR}/install-app.sh"

if [[ "${SKIP_SMOKE:-0}" != "1" ]]; then
  bash "${SCRIPT_DIR}/smoke-test.sh"
fi

cat <<EOF

FleetPulse is running in kind cluster '${CLUSTER_NAME}' (context ${CONTEXT}).

  Web:      kubectl --context ${CONTEXT} -n ${NAMESPACE} port-forward svc/${RELEASE}-web 8080:8080
            http://localhost:8080
  API:      kubectl --context ${CONTEXT} -n ${NAMESPACE} port-forward svc/${RELEASE}-api 8000:8000
            curl http://localhost:8000/health/ready
  Worker:   kubectl --context ${CONTEXT} -n ${NAMESPACE} port-forward deploy/${RELEASE}-gps-worker 9100:9100
            curl http://localhost:9100/health/ready
  Re-test:  bash deploy/kind/scripts/smoke-test.sh
  Redeploy: bash deploy/kind/scripts/build-load-image.sh && bash deploy/kind/scripts/install-app.sh
  Remove:   bash deploy/kind/scripts/cleanup.sh   (deletes ONLY the kind cluster '${CLUSTER_NAME}')
EOF
