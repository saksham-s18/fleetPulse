#!/usr/bin/env bash
# LOCAL TESTING ONLY - SCRAM users and baseline ACLs of the kafka-secure cluster.
# Idempotent: re-running replaces the same credentials and re-adds the same ACLs.
set -euo pipefail

# INTERNAL listener: reachable by Docker DNS from this one-shot container.
connection=(--bootstrap-server kafka-secure:19094
  --command-config /mnt/kafka-secure/admin.properties)
configs=(/opt/kafka/bin/kafka-configs.sh "${connection[@]}")
acls=(/opt/kafka/bin/kafka-acls.sh "${connection[@]}")

"${configs[@]}" --alter --entity-type users --entity-name fleetpulse \
  --add-config 'SCRAM-SHA-512=[iterations=8192,password=local-test-scram-only]'
"${configs[@]}" --alter --entity-type users --entity-name fleetpulse-256 \
  --add-config 'SCRAM-SHA-256=[iterations=8192,password=local-test-scram256-only]'

# One principal per FleetPulse role (least-privilege ACL tests). They start
# with NO permissions; tests grant exactly what app.infrastructure.kafka_acls
# derives for each role. fp-intruder never gets any ACL.
for user in fp-api fp-gps-worker fp-evaluation-worker fp-dlq-replay-worker \
  fp-topic-admin fp-keda fp-intruder; do
  "${configs[@]}" --alter --entity-type users --entity-name "$user" \
    --add-config 'SCRAM-SHA-512=[iterations=8192,password=local-test-role-only]'
done

# Unrestricted TEST identities used by the transport-security and durability
# tests (round trips, topic administration, failure injection). Explicit ACLs,
# not super users, so the authorizer is exercised for them too.
broad=(--allow-principal User:fleetpulse --allow-principal User:fleetpulse-256
  --allow-principal User:fleetpulse-plain --allow-principal User:CN=fleetpulse-client)
"${acls[@]}" --add "${broad[@]}" --operation All --topic '*'
"${acls[@]}" --add "${broad[@]}" --operation All --group '*'
"${acls[@]}" --add "${broad[@]}" --operation All --cluster

"${configs[@]}" --describe --entity-type users
echo "kafka-secure: SCRAM users and baseline ACLs ready"
