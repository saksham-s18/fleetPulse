#!/usr/bin/env bash
# Optional: a minimal Prometheus in namespace `monitoring` that scrapes every
# FleetPulse pod with deploy/prometheus/scrape-config.yaml and evaluates the
# alert rules, with kube-state-metrics for the Kubernetes ones; then checks that
# all targets are up (API under its pod DNS name, so TrustedHost accepts it).
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${KUBECTL}" "${KIND}" "${DOCKER}"
require_cluster

PROM_IMAGE="prom/prometheus:v2.55.1"
# Side-load when possible (offline clusters). Multi-platform images from Docker
# Desktop's containerd store often cannot be imported by `kind load`; the node
# then pulls this public image itself (imagePullPolicy: IfNotPresent).
log "Loading ${PROM_IMAGE} into kind"
if ! { "${DOCKER}" image inspect "${PROM_IMAGE}" >/dev/null 2>&1 \
       && "${KIND}" load docker-image "${PROM_IMAGE}" --name "${CLUSTER_NAME}"; }; then
  warn "could not side-load ${PROM_IMAGE}; the kind node will pull it from the registry"
fi

k create namespace monitoring --dry-run=client -o yaml | k apply -f -
# The scrape token is copied between namespaces without being printed or put on
# a command line. kubectl reads files (not /dev/stdin, which kubectl.exe on
# Windows cannot open), so a private temp dir is used and removed on exit.
workdir="$(mktemp -d)"
trap 'rm -rf "${workdir}"' EXIT
chmod 700 "${workdir}"
( umask 077; secret_value "${NAMESPACE}" fleetpulse-secrets METRICS_AUTH_TOKEN > "${workdir}/token" )
[[ -s "${workdir}/token" ]] || die "Secret fleetpulse-secrets has no METRICS_AUTH_TOKEN (run create-dev-secret.sh)"
k -n monitoring create secret generic fleetpulse-metrics-token \
  --from-file=token="${workdir}/token" --dry-run=client -o yaml | k apply -f - >/dev/null
rm -f "${workdir}/token"

sed "s/names: \[fleetpulse\]/names: [${NAMESPACE}]/" "${REPO_ROOT}/deploy/prometheus/scrape-config.yaml" \
  > "${workdir}/prometheus.yml"
cp "${REPO_ROOT}/ops/prometheus/rules.yml" "${workdir}/rules.yml"
sed "s/namespace=\"fleetpulse\"/namespace=\"${NAMESPACE}\"/g" "${REPO_ROOT}/deploy/prometheus/kubernetes-rules.yml" \
  > "${workdir}/kubernetes-rules.yml"
k -n monitoring create configmap prometheus-config --from-file="${workdir}" \
  --dry-run=client -o yaml | k apply -f -
sed -e "s/namespace: fleetpulse$/namespace: ${NAMESPACE}/" -e "s/--namespaces=fleetpulse$/--namespaces=${NAMESPACE}/" "${KIND_DIR}/monitoring.yaml" | k apply -f -
k -n monitoring rollout restart deploy/prometheus >/dev/null
k -n monitoring rollout status deploy/prometheus --timeout=180s
k -n monitoring rollout status deploy/kube-state-metrics --timeout=180s

log "Waiting for every FleetPulse target to be scraped successfully"
# Targets start as "unknown" until their first scrape (interval 15 s).
for _ in $(seq 1 36); do
  targets="$(k -n monitoring exec deploy/prometheus -- wget -qO- 'http://localhost:9090/api/v1/targets?state=active' 2>/dev/null || true)"
  # grep -c prints 0 and exits 1 when nothing matches (pod still starting);
  # `|| true` keeps `set -e`/pipefail from ending the script silently.
  total="$(grep -o '"health":"[a-z]*"' <<<"${targets}" | grep -c . || true)"
  up="$(grep -o '"health":"up"' <<<"${targets}" | grep -c . || true)"
  if [[ "${total}" -gt 0 && "${up}" == "${total}" ]]; then
    echo "Prometheus targets up: ${up}/${total}"
    exit 0
  fi
  sleep 5
done
echo "Prometheus targets up: ${up:-0}/${total:-0}" >&2
grep -o '"scrapeUrl":"[^"]*"\|"lastError":"[^"]*"\|"health":"[a-z]*"' <<<"${targets}" >&2 || true
die "not every target is up"
