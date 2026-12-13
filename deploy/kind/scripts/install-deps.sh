#!/usr/bin/env bash
# Install the dev-only, ephemeral PostgreSQL / Redis / Kafka into
# `fleetpulse-deps`. Credentials are generated once (random) and kept in
# Secrets inside the cluster; they are never written to the repository.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${KUBECTL}" "${KIND}"
require_cluster

log "Namespace ${DEPS_NAMESPACE}"
k create namespace "${DEPS_NAMESPACE}" --dry-run=client -o yaml | k apply -f -

ensure_password_secret() {
  local name="$1"
  if k -n "${DEPS_NAMESPACE}" get secret "${name}" >/dev/null 2>&1; then
    echo "secret ${DEPS_NAMESPACE}/${name} exists (kept)"
  else
    # The value travels via a private temp file, not the command line.
    local file
    file="$(mktemp -t fleetpulse-secret.XXXXXX)"
    chmod 600 "${file}"
    printf 'password=%s\n' "$(random_hex 24)" >"${file}"
    k -n "${DEPS_NAMESPACE}" create secret generic "${name}" --from-env-file="${file}" >/dev/null
    rm -f "${file}"
    echo "secret ${DEPS_NAMESPACE}/${name} created (random)"
  fi
}
ensure_password_secret postgres-credentials
ensure_password_secret redis-credentials

log "Applying ${KIND_DIR}/dependencies.yaml"
k apply -f "${KIND_DIR}/dependencies.yaml"

log "Waiting for dependencies"
for deploy in postgres redis kafka; do
  k -n "${DEPS_NAMESPACE}" rollout status "deploy/${deploy}" --timeout=300s
done
