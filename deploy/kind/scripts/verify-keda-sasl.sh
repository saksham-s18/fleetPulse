#!/usr/bin/env bash
# Verify the chart's KEDA TriggerAuthentication against a REAL KEDA install and
# the LOCAL SASL_SSL test cluster (Compose profile kafka-secure). LOCAL ONLY.
#
#   1. Positive: chart-rendered TriggerAuthentication + ScaledObject, KEDA's own
#      least-privilege principal (fp-keda, ACLs from `kafka_topic_admin acls
#      --role keda`), SCRAM-SHA-512 over TLS with the local CA and hostname
#      verification. Lag 0 -> 1 replica; lag 60 -> 3; lag 0 -> back to 1.
#   2. Negative: wrong password, missing Secret, untrusted CA: the ScaledObject
#      never becomes Ready/Active and its target is never scaled.
#
# Requires: kind cluster `fleetpulse` with KEDA (install-keda.sh), the
# kafka-secure cluster running and initialised. The Kind node is attached to
# the Compose network for the duration of the run (so the KEDA operator can
# reach kafka-secure:19094) and detached again on exit, together with every
# object, topic and ACL the script created.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${KUBECTL}" "${HELM}" "${DOCKER}"
require_cluster
export MSYS_NO_PATHCONV=1  # Git Bash: keep container paths untouched

NS="${KEDA_VERIFY_NAMESPACE:-keda-sasl-verify}"
NODE="${CLUSTER_NAME}-control-plane"
COMPOSE_NETWORK="${COMPOSE_NETWORK:-fleetpulse_default}"
BROKER="fleetpulse-kafka-secure"
CERTS="${REPO_ROOT}/ops/kafka-secure/certs"
PYTHON="${PYTHON:-${REPO_ROOT}/.venv/Scripts/python.exe}"
[ -x "${PYTHON}" ] || PYTHON="${REPO_ROOT}/.venv/bin/python"
SUFFIX="$(random_hex 4)"
TOPIC="keda.verify.${SUFFIX}"
GROUP="keda.verify.group.${SUFFIX}"
GROUP2="keda.verify.eval.${SUFFIX}"
ROLE_PASSWORD="local-test-role-only"  # ops/kafka-secure/README.md (test only)
TIMEOUT="${KEDA_VERIFY_TIMEOUT:-240}"
attached=""

# Host path for kubectl --from-file (Windows kubectl cannot read /c/... paths).
host_path() { if command -v cygpath >/dev/null 2>&1; then cygpath -w "$1"; else echo "$1"; fi; }

kafka_tool() {  # $1 = tool, rest = args; runs as the local super user `admin`
  local tool="$1"; shift
  "${DOCKER}" exec "${BROKER}" "/opt/kafka/bin/${tool}" --bootstrap-server kafka-secure:19094 \
    --command-config /mnt/kafka-secure/admin.properties "$@"
}

keda_acls() {  # $1 = --add|--remove
  KAFKA_GPS_TOPIC="${TOPIC}" KAFKA_CONSUMER_GROUP_ID="${GROUP}" \
    KAFKA_EVALUATION_CONSUMER_GROUP_ID="${GROUP2}" KAFKA_TOPIC_CONFIG_MODE=verify \
    "${PYTHON}" -m app.workers.kafka_topic_admin acls --role keda --principal User:fp-keda \
    | sed -e 's/^kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CONFIG" //' \
    | while read -r line; do
        if [ "$1" = "--remove" ]; then line="${line/--add/--remove --force}"; fi
        eval "kafka_tool kafka-acls.sh ${line}" >/dev/null
      done
}

cleanup() {
  local status=$?
  set +e
  if [ "${status}" -ne 0 ] && [ "${KEDA_VERIFY_KEEP:-}" = "1" ]; then
    warn "KEDA_VERIFY_KEEP=1: leaving namespace ${NS}, topic ${TOPIC} and ACLs for inspection"
    return
  fi
  log "Cleaning up"
  k delete namespace "${NS}" --ignore-not-found --wait=false >/dev/null
  keda_acls --remove
  kafka_tool kafka-topics.sh --delete --topic "${TOPIC}" >/dev/null 2>&1
  if [ -n "${attached}" ]; then
    "${DOCKER}" network disconnect "${COMPOSE_NETWORK}" "${NODE}" >/dev/null
  fi
}
trap cleanup EXIT

replicas() { k -n "${NS}" get deploy "$1" -o jsonpath='{.spec.replicas}'; }

wait_replicas() {  # $1 = deployment, $2 = expected replicas
  local deadline=$((SECONDS + TIMEOUT))
  while [ "$(replicas "$1")" != "$2" ]; do
    [ "${SECONDS}" -lt "${deadline}" ] || die "$1 did not reach $2 replicas (now $(replicas "$1"))"
    sleep 5
  done
  echo "  $1: $2 replica(s) after $((SECONDS - deadline + TIMEOUT)) s"
}

condition() {  # $1 = scaledobject, $2 = condition type
  k -n "${NS}" get scaledobject "$1" -o jsonpath="{.status.conditions[?(@.type=='$2')].status}"
}

lag() {
  kafka_tool kafka-consumer-groups.sh --describe --group "${GROUP}" 2>/dev/null \
    | awk -v t="${TOPIC}" '$2 == t { sum += $6 } END { print sum + 0 }'
}

log "Attaching the Kind node to ${COMPOSE_NETWORK} (detached again on exit)"
if ! "${DOCKER}" inspect "${NODE}" --format '{{json .NetworkSettings.Networks}}' \
  | grep -q "\"${COMPOSE_NETWORK}\""; then
  "${DOCKER}" network connect "${COMPOSE_NETWORK}" "${NODE}"
  attached=1
fi

log "Topic ${TOPIC} (3 partitions, RF 3, min ISR 2) and group ${GROUP} at the log end"
kafka_tool kafka-topics.sh --create --topic "${TOPIC}" --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2 >/dev/null
kafka_tool kafka-consumer-groups.sh --group "${GROUP}" --topic "${TOPIC}" \
  --reset-offsets --to-latest --execute >/dev/null
keda_acls --add
echo "  ACLs for User:fp-keda:"
kafka_tool kafka-acls.sh --list --principal User:fp-keda | sed -n 's/^[[:space:]]*(principal/    (principal/p'

log "Namespace ${NS}: Secrets, target Deployment, chart-rendered KEDA objects"
k create namespace "${NS}" >/dev/null
k -n "${NS}" create secret generic fleetpulse-kafka-cluster-ca --from-file=ca.crt="$(host_path "${CERTS}/ca.crt")" >/dev/null
k -n "${NS}" create secret generic keda-kafka-user --from-literal=password="${ROLE_PASSWORD}" >/dev/null
for name in fleetpulse-gps-worker bad-password missing-secret rogue-ca; do
  k -n "${NS}" create deployment "${name}" --image=registry.k8s.io/pause:3.10 --replicas=1 >/dev/null
done

"${HELM}" template fleetpulse "$(host_path "${CHART_DIR}")" -n "${NS}" \
  --show-only templates/keda-scaledobjects.yaml \
  --set kafka.bootstrapServers=kafka-secure:19094 \
  --set kafka.gpsTopic="${TOPIC}" --set kafka.gpsPartitions=3 \
  --set kafka.gpsConsumerGroupId="${GROUP}" --set kafka.evaluationConsumerGroupId="${GROUP2}" \
  --set kafka.gpsReplicationFactor=3 --set kafka.minInsyncReplicas=2 \
  --set kafka.security.protocol=SASL_SSL --set kafka.security.sasl.mechanism=SCRAM-SHA-512 \
  --set kafka.security.sasl.username=fleetpulse-gps-worker \
  --set kafka.security.sasl.existingSecret=unused-worker-secret \
  --set kafka.security.tls.existingSecret=fleetpulse-kafka-cluster-ca \
  --set keda.enabled=true --set keda.pollingInterval=5 \
  --set keda.sasl.existingSecret=keda-kafka-user --set keda.sasl.username=fp-keda \
  --set gpsWorker.keda.enabled=true --set gpsWorker.keda.minReplicaCount=1 \
  --set gpsWorker.keda.maxReplicaCount=3 --set gpsWorker.keda.lagThreshold=10 \
  --set gpsWorker.keda.activationLagThreshold=1 --set evaluationWorker.keda.enabled=false \
  --set keda.behavior.scaleUp.stabilizationWindowSeconds=0 \
  --set keda.behavior.scaleDown.stabilizationWindowSeconds=0 \
  --set 'keda.behavior.scaleUp.policies[0].type=Pods' \
  --set 'keda.behavior.scaleUp.policies[0].value=3' \
  --set 'keda.behavior.scaleUp.policies[0].periodSeconds=15' \
  --set 'keda.behavior.scaleDown.policies[0].type=Pods' \
  --set 'keda.behavior.scaleDown.policies[0].value=3' \
  --set 'keda.behavior.scaleDown.policies[0].periodSeconds=15' \
  | k apply -f - >/dev/null
k -n "${NS}" get triggerauthentication,scaledobject

# Negative cases share the chart's trigger metadata, with broken credentials.
negative() {  # $1 = name, $2 = secretTargetRef entries
  cat <<YAML | k apply -f - >/dev/null
apiVersion: keda.sh/v1alpha1
kind: TriggerAuthentication
metadata: {name: $1, namespace: ${NS}}
spec:
  secretTargetRef:
$2
---
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata: {name: $1, namespace: ${NS}}
spec:
  scaleTargetRef: {name: $1}
  pollingInterval: 5
  minReplicaCount: 1
  maxReplicaCount: 3
  triggers:
    - type: kafka
      authenticationRef: {name: $1}
      metadata:
        bootstrapServers: kafka-secure:19094
        consumerGroup: "${GROUP}"
        topic: "${TOPIC}"
        lagThreshold: "10"
        activationLagThreshold: "1"
        offsetResetPolicy: earliest
        sasl: scram_sha512
        tls: enable
YAML
}
k -n "${NS}" create secret generic wrong-password --from-literal=password=not-the-password >/dev/null
k -n "${NS}" create secret generic rogue-ca --from-file=ca.crt="$(host_path "${CERTS}/rogue-ca.crt")" >/dev/null
k -n "${NS}" create secret generic keda-username --from-literal=username=fp-keda >/dev/null
user='    - {parameter: username, name: keda-username, key: username}'
ca='    - {parameter: ca, name: fleetpulse-kafka-cluster-ca, key: ca.crt}'
negative bad-password "${user}
    - {parameter: password, name: wrong-password, key: password}
${ca}"
negative missing-secret "${user}
    - {parameter: password, name: does-not-exist, key: password}
${ca}"
negative rogue-ca "${user}
    - {parameter: password, name: keda-kafka-user, key: password}
    - {parameter: ca, name: rogue-ca, key: ca.crt}"

log "1. Lag 0: the target stays at minReplicaCount"
deadline=$((SECONDS + TIMEOUT))
until [ "$(condition fleetpulse-gps-worker Ready)" = "True" ]; do
  [ "${SECONDS}" -lt "${deadline}" ] || die "ScaledObject never became Ready"
  sleep 5
done
echo "  ScaledObject Ready=True Active=$(condition fleetpulse-gps-worker Active)"
wait_replicas fleetpulse-gps-worker 1

log "2. Produce 60 records (lag 60, threshold 10, 3 partitions): scale to 3"
"${DOCKER}" exec "${BROKER}" bash -c "seq 1 60 | sed 's/.*/vehicle-&:&/' | \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-secure:19094 \
  --producer.config /mnt/kafka-secure/admin.properties --topic ${TOPIC} \
  --property parse.key=true --property key.separator=: >/dev/null"
echo "  lag reported by Kafka: $(lag)"
wait_replicas fleetpulse-gps-worker 3
echo "  Active=$(condition fleetpulse-gps-worker Active)"

log "3. The group catches up (lag 0): scale back down to 1"
kafka_tool kafka-consumer-groups.sh --group "${GROUP}" --topic "${TOPIC}" \
  --reset-offsets --to-latest --execute >/dev/null
echo "  lag reported by Kafka: $(lag)"
wait_replicas fleetpulse-gps-worker 1

log "4. Broken credentials never scale (lag is 60 again for all of them)"
kafka_tool kafka-consumer-groups.sh --group "${GROUP}" --topic "${TOPIC}" \
  --reset-offsets --to-earliest --execute >/dev/null
sleep 45
for name in bad-password missing-secret rogue-ca; do
  ready="$(condition "${name}" Ready)"; active="$(condition "${name}" Active)"
  echo "  ${name}: Ready=${ready:-<none>} Active=${active:-<none>} replicas=$(replicas "${name}")"
  [ "${ready}" != "True" ] || die "${name} became Ready with broken credentials"
  [ "$(replicas "${name}")" = "1" ] || die "${name} was scaled with broken credentials"
done
wait_replicas fleetpulse-gps-worker 3  # the correct one still works meanwhile

log "KEDA operator evidence (last matching log lines)"
k -n keda logs deploy/keda-operator --since=10m 2>/dev/null \
  | grep -iE "bad-password|missing-secret|rogue-ca" \
  | grep -ioE "(sasl[^\"]{0,120}|x509[^\"]{0,120}|certificate[^\"]{0,120}|secret[^\"]{0,80}not found[^\"]{0,40}|authentication[^\"]{0,120})" \
  | sort | uniq -c | head -12 || true

log "KEDA SASL_SSL verification passed"
