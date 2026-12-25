#!/usr/bin/env bash
# Shared settings and helpers for the Kind scripts (Git Bash, Linux, macOS).
# Sourced, not executed. Every kubectl/helm call is pinned to the kind context
# so no other cluster is ever touched.
set -euo pipefail

CLUSTER_NAME="${CLUSTER_NAME:-fleetpulse}"
NAMESPACE="${NAMESPACE:-fleetpulse}"
DEPS_NAMESPACE="${DEPS_NAMESPACE:-fleetpulse-deps}"
RELEASE="${RELEASE:-fleetpulse}"
IMAGE_REPOSITORY="${IMAGE_REPOSITORY:-fleetpulse}"
WEB_IMAGE_REPOSITORY="${WEB_IMAGE_REPOSITORY:-fleetpulse-web}"
# Tools can be overridden, e.g. KIND=/path/to/kind.exe HELM=/path/to/helm.exe
KIND="${KIND:-kind}"
HELM="${HELM:-helm}"
KUBECTL="${KUBECTL:-kubectl}"
DOCKER="${DOCKER:-docker}"
CONTEXT="kind-${CLUSTER_NAME}"
# KEDA chart version installed by install-keda.sh (helm repo kedacore/keda).
KEDA_CHART_VERSION="${KEDA_CHART_VERSION:-}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KIND_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${KIND_DIR}/../.." && pwd)"
CHART_DIR="${REPO_ROOT}/deploy/helm/fleetpulse"

log() { printf '\n==> %s\n' "$*"; }
warn() { printf 'WARNING: %s\n' "$*" >&2; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

k() { "${KUBECTL}" --context "${CONTEXT}" "$@"; }
h() { "${HELM}" --kube-context "${CONTEXT}" "$@"; }

require_tools() {
  local tool
  for tool in "$@"; do
    command -v "${tool}" >/dev/null 2>&1 || die "'${tool}' not found (set KIND/HELM/KUBECTL/DOCKER to its path)"
  done
}

cluster_exists() {
  "${KIND}" get clusters 2>/dev/null | grep -qx "${CLUSTER_NAME}"
}

require_cluster() {
  cluster_exists || die "kind cluster '${CLUSTER_NAME}' does not exist (run create-cluster.sh)"
}

# Random alphanumeric (hex) string without pipes that could SIGPIPE under
# `set -o pipefail`. $1 = number of random bytes (output is twice as long).
random_hex() {
  local bytes="${1:-24}"
  if command -v openssl >/dev/null 2>&1; then
    openssl rand -hex "${bytes}"
  else
    od -An -tx1 -N"${bytes}" /dev/urandom | tr -d ' \n'
  fi
}

# Read one key of a Secret (decoded); empty when the Secret/key is missing.
secret_value() {
  local namespace="$1" name="$2" key="$3" encoded
  encoded="$(k -n "${namespace}" get secret "${name}" -o "jsonpath={.data.${key}}" 2>/dev/null || true)"
  if [[ -n "${encoded}" ]]; then
    printf '%s' "${encoded}" | base64 -d
  fi
}

# Content-addressed tag of a locally built image ($1 = repository), so a rebuild changes the
# Deployment spec and pods roll automatically (pullPolicy is Never).
image_tag() {
  local id repository="${1:-${IMAGE_REPOSITORY}}"
  id="$("${DOCKER}" image inspect "${repository}:dev" --format '{{.Id}}' 2>/dev/null)" \
    || die "image ${repository}:dev not found (run build-load-image.sh)"
  id="${id#sha256:}"
  printf 'sha-%s' "${id:0:12}"
}
