#!/usr/bin/env bash
# Generate LOCAL TESTING ONLY TLS material for the `kafka-secure` Compose profile.
#
# Runs inside the apache/kafka image (one-shot service `kafka-secure-certs`),
# so it behaves the same on Linux, macOS and Windows hosts. Output (gitignored):
#
#   ca.crt / ca.key            local test CA (trusted by the broker and clients)
#   broker.pem                 broker key + certificate (Kafka PEM keystore, all nodes)
#   client.crt / client.key    client certificate for the mutual-TLS listener
#   rogue-ca.crt               an unrelated CA: clients trusting only this must fail
#
# Certificates are short-lived (default 30 days) and regenerated automatically
# when they expire within a day. Never use this material outside a laptop/CI.
set -euo pipefail

out="${1:-/work/certs}"
days="${KAFKA_SECURE_CERT_DAYS:-30}"
mkdir -p "$out"
cd "$out"

if [[ -f ca.crt && -f broker.pem && -f client.crt && -f rogue-ca.crt ]] \
  && openssl x509 -checkend 86400 -noout -in ca.crt >/dev/null \
  && openssl x509 -checkend 86400 -noout -in client.crt >/dev/null \
  && openssl x509 -noout -ext subjectAltName -in broker.crt | grep -q kafka-secure-3; then
  echo "kafka-secure: existing test certificates are still valid"
  exit 0
fi

echo "kafka-secure: generating local test certificates (valid ${days} days)"
rm -f ./*.crt ./*.key ./*.pem ./*.csr ./*.srl ./*.ext

openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days "$days" \
  -keyout ca.key -out ca.crt -subj "/CN=FleetPulse Local Test CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign"

sign() { # name, subject, extensions
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$1.key" -out "$1.csr" -subj "$2"
  printf '%s\n' "$3" >"$1.ext"
  openssl x509 -req -in "$1.csr" -CA ca.crt -CAkey ca.key -CAcreateserial \
    -days "$days" -sha256 -extfile "$1.ext" -out "$1.crt"
  rm -f "$1.csr" "$1.ext"
}

sign broker "/CN=localhost" "basicConstraints=CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:localhost,DNS:kafka-secure,DNS:kafka-secure-2,DNS:kafka-secure-3,IP:127.0.0.1"

sign client "/CN=fleetpulse-client" "basicConstraints=CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth"

# Kafka PEM keystore: PKCS#8 private key followed by the certificate chain.
# broker.crt is kept (public) so the SAN check above can inspect it.
openssl pkcs8 -topk8 -nocrypt -in broker.key -out broker.pkcs8.key
cat broker.pkcs8.key broker.crt ca.crt >broker.pem
rm -f broker.pkcs8.key broker.key

# An unrelated CA for the certificate-validation failure tests.
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days "$days" \
  -keyout rogue-ca.key -out rogue-ca.crt -subj "/CN=Untrusted Rogue CA"
rm -f rogue-ca.key ca.srl

# The broker runs as a different user than the host account that owns the
# bind mount; this is throwaway test material, so readable is fine.
chmod 0644 ./*
echo "kafka-secure: certificates written to ${out}"
