#!/usr/bin/env bash
# Create/refresh the application Secret `fleetpulse-secrets` in the app
# namespace. DATABASE_URL / REDIS_URL are derived from the dependency
# credentials; the JWT secret, service tokens and bootstrap admin password are
# random and reused on later runs (so issued tokens survive a re-run).
# Nothing is printed or written to the repository.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${KUBECTL}" "${KIND}"
require_cluster

SECRET_NAME="${SECRET_NAME:-fleetpulse-secrets}"
ADMIN_EMAIL="${ADMIN_EMAIL:-admin@fleetpulse.dev}"

pg_password="$(secret_value "${DEPS_NAMESPACE}" postgres-credentials password)"
redis_password="$(secret_value "${DEPS_NAMESPACE}" redis-credentials password)"
[[ -n "${pg_password}" && -n "${redis_password}" ]] || die "dependency credentials missing (run install-deps.sh first)"

reuse_or_generate() {
  local key="$1" bytes="$2" current
  current="$(secret_value "${NAMESPACE}" "${SECRET_NAME}" "${key}")"
  if [[ -n "${current}" ]]; then printf '%s' "${current}"; else random_hex "${bytes}"; fi
}

jwt_secret="$(reuse_or_generate AUTH_JWT_SECRET 32)"
service_token="$(reuse_or_generate INTERNAL_SERVICE_TOKEN 24)"
metrics_token="$(reuse_or_generate METRICS_AUTH_TOKEN 16)"
admin_password="$(reuse_or_generate AUTH_BOOTSTRAP_ADMIN_PASSWORD 16)"

log "Namespace ${NAMESPACE}"
k create namespace "${NAMESPACE}" --dry-run=client -o yaml | k apply -f -
# Enforce the Pod Security Standards "restricted" profile: every FleetPulse
# pod (including the migration Job) must satisfy it.
k label namespace "${NAMESPACE}" pod-security.kubernetes.io/enforce=restricted \
  pod-security.kubernetes.io/warn=restricted --overwrite >/dev/null

file="$(mktemp -t fleetpulse-secret.XXXXXX)"
trap 'rm -f "${file}"' EXIT
chmod 600 "${file}"
{
  printf 'DATABASE_URL=postgresql+asyncpg://fleetpulse:%s@postgres.%s.svc.cluster.local:5432/fleetpulse\n' "${pg_password}" "${DEPS_NAMESPACE}"
  printf 'REDIS_URL=redis://:%s@redis.%s.svc.cluster.local:6379/0\n' "${redis_password}" "${DEPS_NAMESPACE}"
  printf 'AUTH_JWT_SECRET=%s\n' "${jwt_secret}"
  printf 'INTERNAL_SERVICE_TOKEN=%s\n' "${service_token}"
  printf 'METRICS_AUTH_TOKEN=%s\n' "${metrics_token}"
  printf 'AUTH_BOOTSTRAP_ADMIN_EMAIL=%s\n' "${ADMIN_EMAIL}"
  printf 'AUTH_BOOTSTRAP_ADMIN_PASSWORD=%s\n' "${admin_password}"
} >"${file}"

log "Applying Secret ${NAMESPACE}/${SECRET_NAME} (values not shown)"
k -n "${NAMESPACE}" create secret generic "${SECRET_NAME}" --from-env-file="${file}" \
  --dry-run=client -o yaml | k apply -f - >/dev/null
k -n "${NAMESPACE}" label secret "${SECRET_NAME}" fleetpulse.io/dev-only=true --overwrite >/dev/null
echo "Secret ${NAMESPACE}/${SECRET_NAME} ready. Admin login: ${ADMIN_EMAIL}; password:"
echo "  kubectl --context ${CONTEXT} -n ${NAMESPACE} get secret ${SECRET_NAME} -o jsonpath='{.data.AUTH_BOOTSTRAP_ADMIN_PASSWORD}' | base64 -d"
