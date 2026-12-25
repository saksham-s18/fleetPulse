#!/usr/bin/env bash
# Negative render checks: every unsafe configuration below must make
# `helm template` fail with the expected message. `helm lint` is not enough:
# it reports template `fail` calls only as [INFO] and still passes.
#
# Usage: deploy/helm/check-render-failures.sh [helm-binary]
set -euo pipefail

helm_bin="${1:-helm}"
chart="$(cd "$(dirname "$0")/fleetpulse" && pwd)"
failures=0

expect_failure() {
  local expected="$1"
  shift
  local output
  if output="$("$helm_bin" template fleetpulse "$chart" -n fleetpulse "$@" 2>&1)"; then
    echo "FAIL (rendered): $*"
    failures=$((failures + 1))
  elif ! grep -qF -- "$expected" <<<"$output"; then
    echo "FAIL (wrong error): $*"
    echo "  expected: $expected"
    echo "  got:      $(grep -m1 'Error' <<<"$output" || true)"
    failures=$((failures + 1))
  else
    echo "ok   refused: $expected"
  fi
}

expect_success() {
  if "$helm_bin" template fleetpulse "$chart" -n fleetpulse "$@" >/dev/null 2>&1; then
    echo "ok   rendered: $*"
  else
    echo "FAIL (refused): $*"
    failures=$((failures + 1))
  fi
}

prod=(-f "$chart/values-production.yaml")
staging=(-f "$chart/values-staging.yaml")
dev=(-f "$chart/values-dev.yaml")

# Transport security
expect_failure "PLAINTEXT is refused in staging/production" "${prod[@]}" \
  --set kafka.security.protocol=PLAINTEXT --set kafka.security.sasl.mechanism= \
  --set kafka.security.sasl.username= --set kafka.security.sasl.existingSecret= \
  --set kafka.security.tls.existingSecret=
expect_failure "sasl.existingSecret is required" "${staging[@]}" \
  --set kafka.security.sasl.existingSecret=
expect_failure "requires kafka.security.sasl.mechanism" "${staging[@]}" \
  --set kafka.security.sasl.mechanism=GSSAPI
expect_failure "sends the password unencrypted" "${dev[@]}" \
  --set kafka.security.protocol=SASL_PLAINTEXT --set kafka.security.sasl.mechanism=PLAIN \
  --set kafka.security.sasl.username=u --set kafka.security.sasl.existingSecret=s
expect_failure "username and usernameKey are mutually exclusive" "${staging[@]}" \
  --set kafka.security.sasl.usernameKey=user
expect_failure "sasl.* is set but kafka.security.protocol=PLAINTEXT" "${dev[@]}" \
  --set kafka.security.sasl.existingSecret=s
expect_failure "tls.* is set but kafka.security.protocol=PLAINTEXT" "${dev[@]}" \
  --set kafka.security.tls.existingSecret=ca
expect_failure "certKey and keyKey must be set together" "${prod[@]}" \
  --set kafka.security.tls.certKey=tls.crt
expect_failure "checkHostname=false is refused" "${prod[@]}" \
  --set kafka.security.tls.checkHostname=false
expect_failure "minimumVersion must be TLSv1.3 or TLSv1.2" "${prod[@]}" \
  --set kafka.security.tls.minimumVersion=TLSv1.1

# Durability
expect_failure "cannot exceed kafka.gpsReplicationFactor" "${prod[@]}" \
  --set kafka.minInsyncReplicas=4
expect_failure "minInsyncReplicas must be at least 1" "${dev[@]}" \
  --set kafka.minInsyncReplicas=0
expect_failure "topicConfigMode must be reconcile or verify" "${dev[@]}" \
  --set kafka.topicConfigMode=overwrite
expect_failure "gpsRetentionMs must be at least" "${dev[@]}" \
  --set kafka.gpsRetentionMs=60000
expect_failure "dlqRetentionMs must be at least" "${dev[@]}" \
  --set kafka.dlqRetentionMs=3600000

# Topic provisioning (separate admin principal)
expect_failure "topicProvisioning.sasl.existingSecret is required" "${prod[@]}" \
  --set kafka.topicProvisioning.sasl.existingSecret=
expect_failure "must differ from kafka.security.sasl.username" "${prod[@]}" \
  --set kafka.topicProvisioning.sasl.username=fleetpulse

# Per-component and KEDA principals must be complete
expect_failure "gpsWorker.kafkaSasl.username or usernameKey is required" "${prod[@]}" \
  --set gpsWorker.kafkaSasl.username=
expect_failure "api.kafkaSasl.existingSecret is required" "${prod[@]}" \
  --set api.kafkaSasl.existingSecret=
expect_failure "keda.sasl.username or keda.sasl.usernameKey is required" "${prod[@]}" \
  --set keda.enabled=true --set keda.sasl.username=

# E-mail: never unencrypted, never with a password outside a Secret
smtp=(--set email.provider=smtp --set email.fromAddress=n@example.com --set email.smtp.host=smtp.example.com)
expect_failure "email.fromAddress is required" "${prod[@]}" --set email.provider=smtp
expect_failure "email.smtp.host is required" "${prod[@]}" \
  --set email.provider=smtp --set email.fromAddress=n@example.com
expect_failure "sends messages and credentials unencrypted" "${prod[@]}" "${smtp[@]}" \
  --set email.smtp.security=none
expect_failure "email.smtp.existingSecret is required" "${prod[@]}" "${smtp[@]}" \
  --set email.smtp.username=u
expect_failure "capture sends nothing" "${staging[@]}" \
  --set email.provider=capture --set email.fromAddress=n@example.com
expect_failure "needs notificationWorker.enabled=true" "${prod[@]}" "${smtp[@]}" \
  --set notificationWorker.enabled=false
expect_failure "config.SMTP_PASSWORD is a secret" "${dev[@]}" --set config.SMTP_PASSWORD=x
expect_success "${prod[@]}" "${smtp[@]}" --set email.smtp.username=u \
  --set email.smtp.existingSecret=fleetpulse-smtp
expect_success "${dev[@]}" --set email.provider=capture --set email.fromAddress=n@example.com
expect_success "${prod[@]}" --set notificationWorker.enabled=false

# One origin over HTTPS: web application and /api behind the same host
expect_failure "ingress.host is required" "${prod[@]}" --set ingress.host=
expect_failure "ingress.tls.secretName is required" "${prod[@]}" --set ingress.tls.secretName=
expect_failure "config.TRUSTED_PROXY_CIDRS must name" "${prod[@]}" --set config.TRUSTED_PROXY_CIDRS=
expect_failure "must not trust every address" "${prod[@]}" --set config.TRUSTED_PROXY_CIDRS=0.0.0.0/0
expect_failure "ingress.enabled requires web.enabled and api.enabled" "${prod[@]}" --set web.enabled=false
expect_failure "AUTH_SESSION_COOKIE_SECURE must not be false" "${staging[@]}" \
  --set-string config.AUTH_SESSION_COOKIE_SECURE=false
expect_failure "AUTH_ENABLED must not be false" "${prod[@]}" --set-string config.AUTH_ENABLED=false
expect_failure "web.mapTiles needs url and attribution" "${dev[@]}" \
  --set web.mapTiles.url=https://tiles.example.com/x.png
expect_failure "web.mapTiles.url must be an https address" "${prod[@]}" \
  --set web.mapTiles.url=http://tiles.example.com/x.png --set web.mapTiles.attribution=x

# Backups: a role of their own, a place to keep them
expect_failure "backup.existingSecret is required" "${prod[@]}" --set backup.existingSecret=
expect_failure "backup.existingSecret must not be the application Secret" "${prod[@]}" \
  --set backup.existingSecret=fleetpulse-secrets
expect_failure "backup.existingClaim is required" "${prod[@]}" --set backup.existingClaim=
expect_failure "backup.keep.daily must be at least 1" "${prod[@]}" --set backup.keep.daily=0

# PostgreSQL must have room for every connection the pools may open
expect_failure "database connections, but database.maxConnections" "${prod[@]}" \
  --set database.maxConnections=100
expect_success "${prod[@]}" --set database.maxConnections=0

# Explicit opt-ins that must keep working
expect_success "${staging[@]}" --set kafka.security.protocol=PLAINTEXT \
  --set kafka.security.allowPlaintext=true --set kafka.security.sasl.mechanism= \
  --set kafka.security.sasl.username= --set kafka.security.sasl.existingSecret= \
  --set kafka.security.tls.existingSecret=
expect_success "${prod[@]}" --set keda.enabled=true
expect_success "${prod[@]}" --set kafka.security.tls.certKey=tls.crt \
  --set kafka.security.tls.keyKey=tls.key
expect_success "${prod[@]}" --set 'kafka.topicProvisioning.approveDataLoss={gps.events}'

if [ "$failures" -ne 0 ]; then
  echo "$failures render check(s) failed"
  exit 1
fi
echo "all render checks passed"
