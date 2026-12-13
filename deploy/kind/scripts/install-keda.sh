#!/usr/bin/env bash
# Optional: install KEDA (helm chart kedacore/keda) into namespace `keda`.
# Uses `--repo` so the user's Helm repository list is not modified.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${HELM}" "${KUBECTL}" "${KIND}"
require_cluster

version="${KEDA_CHART_VERSION:-2.21.1}"
log "Installing KEDA chart ${version} into namespace keda"
h upgrade --install keda keda \
  --repo https://kedacore.github.io/charts \
  --version "${version}" \
  --namespace keda --create-namespace \
  --wait --timeout 10m

k -n keda rollout status deploy/keda-operator --timeout=300s
k get crd scaledobjects.keda.sh >/dev/null && echo "KEDA CRDs installed"
