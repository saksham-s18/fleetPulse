# Local SASL_SSL Kafka cluster (LOCAL TESTING ONLY)

A separate three-broker KRaft cluster with ACL authorization (Compose profile `kafka-secure`) for
exercising Kafka transport security and durability on a laptop or in CI. The
default PLAINTEXT broker (`kafka`, port 9092) is not affected and remains the
local default.

**Everything here is test material.** The CA, keys and passwords below are
public (they are in this repository or generated on your machine) and must
never be used for anything other than local testing.

## Topology

| Node | Role | Host listeners (127.0.0.1 only) | Internal |
| --- | --- | --- | --- |
| `kafka-secure` (id 1) | broker + controller | `9094` SASL_SSL, `9095` SSL with required client certificate | `kafka-secure:19094` (inter-broker), `kafka-secure:9093` (controller, PLAINTEXT on the Compose network only) |
| `kafka-secure-2` (id 2) | broker | `9096` SASL_SSL, `9097` SSL with required client certificate | `kafka-secure-2:19094` |
| `kafka-secure-3` (id 3) | broker | `9098` SASL_SSL, `9099` SSL with required client certificate | `kafka-secure-3:19094` |

- TLS 1.3 and 1.2 are accepted by the brokers; FleetPulse clients default to
  a TLS 1.3 minimum.
- SCRAM-SHA-512, SCRAM-SHA-256 and PLAIN are enabled on the SASL listeners.
- Authorization: KRaft `StandardAuthorizer`, deny by default. `admin`
  (inter-broker, tools) and `ANONYMOUS` (the PLAINTEXT controller listener,
  reachable only on the Compose network) are super users. The broad test
  identities below get explicit `All` ACLs from `init-scram.sh`; the role
  principals get nothing until a test grants exactly their role's ACLs.
- Three brokers give the production shape (replication factor 3,
  `min.insync.replicas=2`): one broker down still accepts writes, two down
  refuse them. Kafka caps the effective minimum at the replication factor, so a
  single broker can never refuse a write for missing replicas.
- Broker data lives in the containers (`/tmp/kafka-secure-logs`); no named
  volume is created. Recreating the containers starts an empty cluster (re-run
  the init step).

## Start

```bash
docker compose --profile kafka-secure up -d --wait kafka-secure kafka-secure-2 kafka-secure-3
docker compose --profile kafka-secure run --rm kafka-secure-init   # SCRAM users + ACLs
```

The one-shot `kafka-secure-certs` service runs first and writes the TLS material
to `ops/kafka-secure/certs/` (gitignored). Existing material is reused until it
expires within a day (default validity 30 days, `KAFKA_SECURE_CERT_DAYS`).

On Linux the generator runs as uid 1000 inside the image; if your user differs,
create the directory first: `mkdir -p ops/kafka-secure/certs && chmod 0777
ops/kafka-secure/certs`.

Stop without losing anything else:

```bash
docker compose --profile kafka-secure stop kafka-secure kafka-secure-2 kafka-secure-3
```

## Local test credentials

| User | Mechanism | Password | Created by |
| --- | --- | --- | --- |
| `fleetpulse` | SCRAM-SHA-512 | `local-test-scram-only` | `init-scram.sh` |
| `fleetpulse-256` | SCRAM-SHA-256 | `local-test-scram256-only` | `init-scram.sh` |
| `fleetpulse-plain` | PLAIN | `local-test-plain-only` | `server.properties` (JAAS) |
| `admin` | PLAIN | `local-test-admin-only` | `server.properties` (JAAS; super user: inter-broker, CLI tools, health checks) |
| `fp-api`, `fp-gps-worker`, `fp-evaluation-worker`, `fp-dlq-replay-worker`, `fp-topic-admin`, `fp-keda`, `fp-intruder` | SCRAM-SHA-512 | `local-test-role-only` | `init-scram.sh` (no ACLs; granted per test) |

`fleetpulse`, `fleetpulse-256`, `fleetpulse-plain` and the mutual-TLS client
(`User:CN=fleetpulse-client`) are unrestricted test identities (`All` on every
topic, group and the cluster) for the transport and durability tests.

Mutual TLS (ports 9095/9097): `certs/client.crt` + `certs/client.key`.

## Files

| File | Purpose |
| --- | --- |
| `generate-certs.sh` | CA, broker certificate (SANs `localhost`, `kafka-secure`, `kafka-secure-2`, `kafka-secure-3`, `127.0.0.1`), client certificate, and an unrelated `rogue-ca.crt` used to prove untrusted CAs are rejected |
| `server.properties` / `server-2.properties` / `server-3.properties` | broker configuration (file-input mode of the `apache/kafka` image, PEM key/trust stores, authorizer) |
| `admin.properties` | admin client configuration for the Kafka CLI tools and health checks |
| `init-scram.sh` | creates the SCRAM users and the baseline ACLs |

Shell scripts must keep LF line endings (`.gitattributes`); they run inside
Linux containers.

## Run FleetPulse against it

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9094,localhost:9096,localhost:9098
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=SCRAM-SHA-512
KAFKA_SASL_USERNAME=fleetpulse
KAFKA_SASL_PASSWORD=local-test-scram-only
KAFKA_SSL_CAFILE=ops/kafka-secure/certs/ca.crt
```

## Tests

```bash
pytest -m kafka_secure -p no:cacheprovider
```

The tests fail (they do not skip) when the cluster is not running. They stop
and restart brokers to inject failures and always restart them before
returning. ACL tests grant and revoke role ACLs on their own unique topics.

KEDA against this cluster (Kind cluster with KEDA required):
`HELM=... bash deploy/kind/scripts/verify-keda-sasl.sh`. It attaches the Kind
node to the Compose network for the run and detaches it on exit.

## Rotating the local material

Delete the generated files (`rm ops/kafka-secure/certs/*`, local test material
only) and recreate the brokers, or wait for expiry: the generator replaces
certificates that expire within a day the next time the profile starts.
Production rotation is described in `deploy/README.md`, "Kafka security".
