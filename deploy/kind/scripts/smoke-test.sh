#!/usr/bin/env bash
# Smoke test of a FleetPulse release in the Kind cluster.
#   1. every Deployment of the release becomes Available
#   2. the database schema is at the Alembic head (migration hook ran)
#   3. API /health/live and /health/ready through a port-forward (+ Host check, /metrics auth)
#   4. every worker's /health/live and /health/ready on its metrics port (kubectl exec)
#   5. the control tower answers and forwards /api
#   6. optional end-to-end: API -> Kafka -> gps-worker -> Redis (SMOKE_E2E=0 to skip)
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${KUBECTL}" "${KIND}" curl
require_cluster

TIMEOUT="${SMOKE_TIMEOUT:-300s}"
API_LOCAL_PORT="${API_LOCAL_PORT:-18000}"
failures=0
pass() { printf '  PASS  %s\n' "$*"; }
fail() { printf '  FAIL  %s\n' "$*"; failures=$((failures + 1)); }
expect_code() { # description expected actual
  if [[ "$3" == "$2" ]]; then pass "$1 -> $3"; else fail "$1 -> $3 (expected $2)"; fi
}

log "1. Deployments of release '${RELEASE}' in '${NAMESPACE}'"
mapfile -t deploys < <(k -n "${NAMESPACE}" get deploy -l "app.kubernetes.io/instance=${RELEASE}" \
  -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | tr -d '\r')
[[ ${#deploys[@]} -gt 0 ]] || die "no Deployments found for release ${RELEASE}"
for d in "${deploys[@]}"; do
  if k -n "${NAMESPACE}" wait --for=condition=Available "deploy/${d}" --timeout="${TIMEOUT}" >/dev/null; then
    pass "deploy/${d} Available ($(k -n "${NAMESPACE}" get deploy "${d}" -o jsonpath='{.status.readyReplicas}/{.status.replicas}') ready)"
  else
    fail "deploy/${d} not Available"
  fi
done

API_DEPLOY="${RELEASE}-api"
WEB_DEPLOY="${RELEASE}-web"

log "2. Migrations"
current="$(k -n "${NAMESPACE}" exec "deploy/${API_DEPLOY}" -- alembic current 2>/dev/null | tr -d '\r' || true)"
if grep -q '(head)' <<<"${current}"; then pass "alembic current: ${current}"; else fail "alembic current: '${current}'"; fi

log "3. API through port-forward (localhost:${API_LOCAL_PORT})"
pf_log="$(mktemp -t fleetpulse-pf.XXXXXX)"
k -n "${NAMESPACE}" port-forward "svc/${API_DEPLOY}" "${API_LOCAL_PORT}:8000" >"${pf_log}" 2>&1 &
pf_pid=$!
trap 'kill ${pf_pid} 2>/dev/null || true; rm -f "${pf_log}"' EXIT
for _ in $(seq 1 30); do
  curl -s -o /dev/null "http://127.0.0.1:${API_LOCAL_PORT}/health/live" && break
  sleep 1
done
base="http://127.0.0.1:${API_LOCAL_PORT}"
expect_code "GET /health/live" 200 "$(curl -s -o /dev/null -w '%{http_code}' -H 'Host: localhost' "${base}/health/live")"
expect_code "GET /health/ready" 200 "$(curl -s -o /dev/null -w '%{http_code}' -H 'Host: localhost' "${base}/health/ready")"
echo "        ready body: $(curl -s -H 'Host: localhost' "${base}/health/ready")"
allowed="$(k -n "${NAMESPACE}" get configmap "${RELEASE}-config" -o jsonpath='{.data.ALLOWED_HOSTS}')"
if [[ "${allowed}" != *'*'* ]]; then
  expect_code "GET /health/live with unlisted Host (TrustedHost)" 400 \
    "$(curl -s -o /dev/null -w '%{http_code}' -H 'Host: not-allowed.invalid' "${base}/health/live")"
fi
metrics_token="$(secret_value "${NAMESPACE}" fleetpulse-secrets METRICS_AUTH_TOKEN)"
if [[ -n "${metrics_token}" ]]; then
  code="$(curl -s -o /dev/null -w '%{http_code}' -H 'Host: localhost' "${base}/metrics")"
  if [[ "${code}" == 401 || "${code}" == 403 ]]; then pass "GET /metrics without token -> ${code}"; else fail "GET /metrics without token -> ${code} (expected 401/403)"; fi
  expect_code "GET /metrics with token" 200 \
    "$(curl -s -o /dev/null -w '%{http_code}' -H 'Host: localhost' -H "Authorization: Bearer ${metrics_token}" "${base}/metrics")"
else
  expect_code "GET /metrics" 200 "$(curl -s -o /dev/null -w '%{http_code}' -H 'Host: localhost' "${base}/metrics")"
fi

log "4. Worker health endpoints (kubectl exec, in-pod loopback)"
probe_py='import sys, urllib.request, urllib.error
port, path = sys.argv[1], sys.argv[2]
try:
    r = urllib.request.urlopen(f"http://127.0.0.1:{port}/{path}", timeout=5); print(r.status)
except urllib.error.HTTPError as e:
    print(e.code)
except Exception as e:
    print("ERR", type(e).__name__)'
for d in "${deploys[@]}"; do
  [[ "${d}" == "${API_DEPLOY}" || "${d}" == "${WEB_DEPLOY}" ]] && continue
  port="$(k -n "${NAMESPACE}" get deploy "${d}" -o jsonpath='{.spec.template.spec.containers[0].ports[?(@.name=="metrics")].containerPort}')"
  # No leading slash: Git Bash would rewrite "/health/..." into a Windows path.
  for path in health/live health/ready; do
    code="$(k -n "${NAMESPACE}" exec "deploy/${d}" -- python -c "${probe_py}" "${port}" "${path}" 2>/dev/null | tr -d '\r' || true)"
    expect_code "${d} :${port}/${path}" 200 "${code}"
  done
done

log "5. Control tower (kubectl exec, in-pod loopback)"
page="$(k -n "${NAMESPACE}" exec "deploy/${WEB_DEPLOY}" -- wget -qO- http://127.0.0.1:8080/any/page 2>/dev/null || true)"
if grep -q '<div id="root">' <<<"${page}"; then pass "serves the application"; else fail "does not serve the application"; fi
answer="$(k -n "${NAMESPACE}" exec "deploy/${WEB_DEPLOY}" -- wget -SqO /dev/null --header "Host: localhost" \
  http://127.0.0.1:8080/api/v1/auth/me 2>&1 | grep -o 'HTTP/1.1 [0-9]*' | head -1 || true)"
expect_code "GET /api/v1/auth/me through the control tower, signed out" "HTTP/1.1 401" "${answer}"

if [[ "${SMOKE_E2E:-1}" == "1" ]]; then
  log "6. End-to-end: API -> Kafka -> gps-worker -> Redis"
  if k -n "${NAMESPACE}" exec -i "deploy/${API_DEPLOY}" -- python - <"${SCRIPT_DIR}/smoke_e2e.py"; then
    pass "end-to-end GPS ingestion"
  else
    fail "end-to-end GPS ingestion"
  fi
fi

if k get crd scaledobjects.keda.sh >/dev/null 2>&1; then
  log "KEDA ScaledObjects"
  k -n "${NAMESPACE}" get scaledobjects,hpa 2>/dev/null || true
fi

echo
if [[ ${failures} -eq 0 ]]; then
  echo "SMOKE TEST PASSED"
else
  echo "SMOKE TEST FAILED (${failures} check(s))"
  exit 1
fi
