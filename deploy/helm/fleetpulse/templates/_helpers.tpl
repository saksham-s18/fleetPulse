{{/* ======================================================================
Naming and labels
====================================================================== */}}

{{- define "fleetpulse.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "fleetpulse.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "fleetpulse.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Labels shared by every resource of the release. */}}
{{- define "fleetpulse.labels" -}}
helm.sh/chart: {{ include "fleetpulse.chart" . }}
{{ include "fleetpulse.selectorLabels" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: fleetpulse
{{- with .Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{- define "fleetpulse.selectorLabels" -}}
app.kubernetes.io/name: {{ include "fleetpulse.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* Labels of one component. Args: dict "root" $ "name" "<component>" */}}
{{- define "fleetpulse.componentLabels" -}}
{{ include "fleetpulse.labels" .root }}
app.kubernetes.io/component: {{ .name }}
{{- end -}}

{{- define "fleetpulse.componentSelectorLabels" -}}
{{ include "fleetpulse.selectorLabels" .root }}
app.kubernetes.io/component: {{ .name }}
{{- end -}}

{{/* Resource name of one component, e.g. "fleetpulse-gps-worker". */}}
{{- define "fleetpulse.componentFullname" -}}
{{- printf "%s-%s" (include "fleetpulse.fullname" .root) .name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "fleetpulse.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "fleetpulse.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "fleetpulse.configMapName" -}}
{{- printf "%s-config" (include "fleetpulse.fullname" .) -}}
{{- end -}}

{{- define "fleetpulse.secretName" -}}
{{- required "secret.existingSecret is required: create a Secret with DATABASE_URL, REDIS_URL and AUTH_JWT_SECRET (see deploy/README.md)" .Values.secret.existingSecret -}}
{{- end -}}

{{- define "fleetpulse.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) -}}
{{- end -}}
{{- end -}}

{{/* The control tower and the backup tools have images of their own. */}}
{{- define "fleetpulse.webTag" -}}
{{- .Values.web.image.tag | default .Values.image.tag | default .Chart.AppVersion -}}
{{- end -}}

{{- define "fleetpulse.webImage" -}}
{{- $image := .Values.web.image -}}
{{- if $image.digest -}}
{{- printf "%s@%s" $image.repository $image.digest -}}
{{- else -}}
{{- printf "%s:%s" $image.repository (include "fleetpulse.webTag" .) -}}
{{- end -}}
{{- end -}}

{{- define "fleetpulse.webLabels" -}}
{{- $labels := include "fleetpulse.componentLabels" (dict "root" . "name" "web") | fromYaml -}}
{{- $_ := set $labels "app.kubernetes.io/version" (include "fleetpulse.webTag" .) -}}
{{- toYaml $labels -}}
{{- end -}}

{{- define "fleetpulse.backupImage" -}}
{{- $image := .Values.backup.image -}}
{{- if $image.digest -}}
{{- printf "%s@%s" $image.repository $image.digest -}}
{{- else -}}
{{- printf "%s:%s" $image.repository $image.tag -}}
{{- end -}}
{{- end -}}

{{/* ======================================================================
Component registry. One entry per process; every per-component template
(Deployments, Services, PDBs, NetworkPolicies, KEDA) ranges over this list,
so adding a worker means one entry here plus one values block.

  type        api | worker
  singleton   at most one replica (and Recreate strategy)
  consumer    Kafka consumer group key ("gps" / "evaluation"); KEDA-eligible
  deps        backends for the egress NetworkPolicy
====================================================================== */}}
{{- define "fleetpulse.componentDefs" -}}
- name: api
  key: api
  type: api
  deps: [postgresql, kafka, redis]
- name: gps-worker
  key: gpsWorker
  type: worker
  consumer: gps
  deps: [postgresql, kafka, redis]
- name: evaluation-worker
  key: evaluationWorker
  type: worker
  consumer: evaluation
  deps: [postgresql, kafka]
- name: alert-monitor
  key: alertMonitor
  type: worker
  singleton: true
  deps: [postgresql]
- name: replay-worker
  key: replayWorker
  type: worker
  deps: [postgresql, redis]
- name: dlq-replay-worker
  key: dlqReplayWorker
  type: worker
  deps: [postgresql, kafka]
- name: retention-worker
  key: retentionWorker
  type: worker
  singleton: true
  deps: [postgresql]
- name: notification-worker
  key: notificationWorker
  type: worker
  deps: [postgresql, smtp]
{{- end -}}

{{/*
Resolve a component's effective values into .out (a dict, mutated in place).
Workers inherit every top-level key of workerDefaults they do not set. Key
presence (hasKey) is used instead of merge/mergeOverwrite so `false` and 0
in a component block are honoured.
Args: dict "root" $ "def" <def> "out" (dict)
*/}}
{{- define "fleetpulse.componentValues" -}}
{{- $src := index .root.Values .def.key | default dict -}}
{{- range $k, $v := $src }}{{- $_ := set $.out $k $v -}}{{- end -}}
{{- if eq .def.type "worker" -}}
{{- range $k, $v := .root.Values.workerDefaults }}
{{- if not (hasKey $.out $k) }}{{- $_ := set $.out $k $v -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* "true" when KEDA manages this component's replica count. Args: dict "root" $ "def" <def> "c" <values> */}}
{{- define "fleetpulse.kedaManaged" -}}
{{- if and .root.Values.keda.enabled .def.consumer .c.enabled (dig "keda" "enabled" false .c) -}}true{{- end -}}
{{- end -}}

{{/* Container port of a component. */}}
{{- define "fleetpulse.componentPort" -}}
{{- if eq .def.type "api" -}}{{ .c.port }}{{- else -}}{{ .c.metricsPort }}{{- end -}}
{{- end -}}

{{- define "fleetpulse.componentPortName" -}}
{{- if eq .def.type "api" -}}http{{- else -}}metrics{{- end -}}
{{- end -}}

{{/* ======================================================================
Configuration
====================================================================== */}}

{{/* Keys that must only ever come from the Secret. */}}
{{- define "fleetpulse.secretOnlyKeys" -}}
DATABASE_URL,REDIS_URL,AUTH_JWT_SECRET,INTERNAL_SERVICE_TOKEN,METRICS_AUTH_TOKEN,AUTH_BOOTSTRAP_ADMIN_EMAIL,AUTH_BOOTSTRAP_ADMIN_PASSWORD,KAFKA_SASL_PASSWORD,KAFKA_SSL_KEY_PASSWORD,SMTP_USERNAME,SMTP_PASSWORD
{{- end -}}

{{/* "true" for the environments in which unsafe settings are refused. */}}
{{- define "fleetpulse.deployed" -}}
{{- if has (lower (toString (.Values.config.APP_ENV | default "development"))) (list "staging" "production") -}}true{{- end -}}
{{- end -}}

{{/* /config.json of the control tower: public, read by every browser. */}}
{{- define "fleetpulse.webConfig" -}}
{{- $tiles := .Values.web.mapTiles -}}
{{- if ne (not $tiles.url) (not $tiles.attribution) -}}
{{- fail "web.mapTiles needs url and attribution: tile servers require the attribution to be shown" -}}
{{- end -}}
{{- if and $tiles.url (not (hasPrefix "https://" $tiles.url)) -}}
{{- fail "web.mapTiles.url must be an https address" -}}
{{- end -}}
{{- $map := ternary (dict "url" $tiles.url "attribution" $tiles.attribution) nil (not (empty $tiles.url)) -}}
{{- $register := eq (toString .Values.config.ORGANIZATION_SELF_REGISTRATION_ENABLED) "true" -}}
{{- dict "mapTiles" $map "liveRefreshSeconds" (int .Values.web.liveRefreshSeconds) "selfRegistration" $register | toPrettyJson -}}
{{- end -}}

{{/* Origin of the tile server for the content security policy ({s} is a subdomain). */}}
{{- define "fleetpulse.mapTileOrigin" -}}
{{- with .Values.web.mapTiles.url -}}
{{- regexFind "^https://[^/]+" . | replace "{s}" "*" -}}
{{- end -}}
{{- end -}}

{{/*
Everything about being reachable from outside: one host for the control tower and
/api, over HTTPS, with the client's address taken from the ingress controller only.
*/}}
{{- define "fleetpulse.validateIngress" -}}
{{- $deployed := include "fleetpulse.deployed" . -}}
{{- $config := .Values.config -}}
{{- if $deployed -}}
{{- if eq (lower (toString $config.AUTH_ENABLED)) "false" -}}
{{- fail "config.AUTH_ENABLED must not be false in staging/production" -}}
{{- end -}}
{{- if eq (lower (toString $config.AUTH_SESSION_COOKIE_SECURE)) "false" -}}
{{- fail "config.AUTH_SESSION_COOKIE_SECURE must not be false in staging/production: the session cookie would travel unencrypted" -}}
{{- end -}}
{{- end -}}
{{- $proxies := splitList "," (toString ($config.TRUSTED_PROXY_CIDRS | default "") | nospace) -}}
{{- range $proxies -}}
{{- if or (eq . "*") (hasSuffix "/0" .) -}}
{{- fail "config.TRUSTED_PROXY_CIDRS must not trust every address: clients could choose the address they are limited by" -}}
{{- end -}}
{{- end -}}
{{- $i := .Values.ingress -}}
{{- if $i.enabled -}}
{{- if not $i.host -}}{{- fail "ingress.host is required with ingress.enabled" -}}{{- end -}}
{{- if not (and .Values.web.enabled .Values.api.enabled) -}}
{{- fail "ingress.enabled requires web.enabled and api.enabled: both are served from ingress.host" -}}
{{- end -}}
{{- if and $deployed (not $i.tls.secretName) -}}
{{- fail "ingress.tls.secretName is required in staging/production: browsers drop the session cookie without HTTPS" -}}
{{- end -}}
{{- if and $deployed (not (compact $proxies)) -}}
{{- fail "config.TRUSTED_PROXY_CIDRS must name the addresses of the ingress controller in staging/production: without it all clients share one address, and one attacker can lock out every sign-in" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* DB_POOL_SIZE + DB_MAX_OVERFLOW of one component. Args: dict "root" $ "c" <values> */}}
{{- define "fleetpulse.poolCapacity" -}}
{{- $config := .root.Values.config -}}
{{- $own := dig "dbPool" dict .c -}}
{{- $size := $own.size | default ($config.DB_POOL_SIZE | default 5) -}}
{{- $overflow := ternary $own.maxOverflow ($config.DB_MAX_OVERFLOW | default 10) (hasKey $own "maxOverflow") -}}
{{- add (int $size) (int $overflow) -}}
{{- end -}}

{{/*
Most PostgreSQL connections the release can open at once: the pools of every process,
at the largest number of replicas, during a rolling update. Plus 3 for the migration
and the backup.
*/}}
{{- define "fleetpulse.databaseConnections" -}}
{{- $total := 3 -}}
{{- range $def := include "fleetpulse.componentDefs" . | fromYamlArray -}}
{{- $c := dict -}}
{{- include "fleetpulse.componentValues" (dict "root" $ "def" $def "out" $c) -}}
{{- if $c.enabled -}}
{{- $processes := int $c.replicaCount -}}
{{- if eq $def.type "api" -}}
{{- $processes = include "fleetpulse.apiMaxProcesses" $ | int -}}
{{- else if not $def.singleton -}}
{{- if include "fleetpulse.kedaManaged" (dict "root" $ "def" $def "c" $c) -}}
{{- $processes = int $c.keda.maxReplicaCount -}}
{{- end -}}
{{- $processes = add $processes 1 -}}
{{- end -}}
{{- $total = add $total (mul $processes (include "fleetpulse.poolCapacity" (dict "root" $ "c" $c) | int)) -}}
{{- end -}}
{{- end -}}
{{- $total -}}
{{- end -}}

{{- define "fleetpulse.validateDatabase" -}}
{{- $limit := int .Values.database.maxConnections -}}
{{- if gt $limit 0 -}}
{{- $needed := include "fleetpulse.databaseConnections" . | int -}}
{{- $free := sub $limit (int .Values.database.reservedConnections) -}}
{{- if gt $needed (int $free) -}}
{{- fail (printf "this release can open %d database connections, but database.maxConnections=%d leaves %d: use fewer replicas, smaller pools (config.DB_POOL_SIZE, DB_MAX_OVERFLOW, <worker>.dbPool), a connection pooler or a larger server" $needed $limit $free) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Non-secret settings as a flat YAML map (ConfigMap data, and inline env of the
migration hook). Also validates combinations the application would reject at
startup, so the mistake surfaces at `helm template` time.
*/}}
{{- define "fleetpulse.configData" -}}
{{- $cfg := dict -}}
{{- $secretOnly := splitList "," (include "fleetpulse.secretOnlyKeys" .) -}}
{{- range $k, $v := .Values.config -}}
{{- if has (upper $k) $secretOnly -}}
{{- fail (printf "config.%s is a secret: put it in the Secret referenced by secret.existingSecret, not in values" $k) -}}
{{- end -}}
{{- $_ := set $cfg (upper $k) (toString $v) -}}
{{- end -}}
{{- range $k, $v := .Values.retention.config -}}
{{- $_ := set $cfg (upper $k) (toString $v) -}}
{{- end -}}
{{- if not (hasKey $cfg "RATE_LIMIT_FALLBACK_REPLICAS") -}}
{{- $_ := set $cfg "RATE_LIMIT_FALLBACK_REPLICAS" (include "fleetpulse.apiMaxProcesses" .) -}}
{{- end -}}
{{- $_ := set $cfg "KAFKA_BOOTSTRAP_SERVERS" (toString .Values.kafka.bootstrapServers) -}}
{{- $_ := set $cfg "KAFKA_GPS_TOPIC" (toString .Values.kafka.gpsTopic) -}}
{{- $_ := set $cfg "KAFKA_GPS_PARTITIONS" (toString .Values.kafka.gpsPartitions) -}}
{{- $_ := set $cfg "KAFKA_GPS_REPLICATION_FACTOR" (toString .Values.kafka.gpsReplicationFactor) -}}
{{- $_ := set $cfg "KAFKA_CONSUMER_GROUP_ID" (toString .Values.kafka.gpsConsumerGroupId) -}}
{{- $_ := set $cfg "KAFKA_EVALUATION_CONSUMER_GROUP_ID" (toString .Values.kafka.evaluationConsumerGroupId) -}}
{{- include "fleetpulse.validateKafka" . -}}
{{- $sec := .Values.kafka.security -}}
{{- $_ := set $cfg "KAFKA_MIN_INSYNC_REPLICAS" (toString .Values.kafka.minInsyncReplicas) -}}
{{- $_ := set $cfg "KAFKA_GPS_RETENTION_MS" (toString (int64 .Values.kafka.gpsRetentionMs)) -}}
{{- $_ := set $cfg "KAFKA_DLQ_RETENTION_MS" (toString (int64 .Values.kafka.dlqRetentionMs)) -}}
{{- $_ := set $cfg "KAFKA_TOPIC_CONFIG_MODE" (toString .Values.kafka.topicConfigMode) -}}
{{- $_ := set $cfg "KAFKA_SECURITY_PROTOCOL" (upper $sec.protocol) -}}
{{- $_ := set $cfg "KAFKA_ALLOW_PLAINTEXT" (toString $sec.allowPlaintext) -}}
{{- if hasPrefix "SASL_" (upper $sec.protocol) -}}
{{- $_ := set $cfg "KAFKA_SASL_MECHANISM" (upper $sec.sasl.mechanism) -}}
{{- if $sec.sasl.username -}}
{{- $_ := set $cfg "KAFKA_SASL_USERNAME" (toString $sec.sasl.username) -}}
{{- end -}}
{{- end -}}
{{- if has (upper $sec.protocol) (list "SSL" "SASL_SSL") -}}
{{- $_ := set $cfg "KAFKA_SSL_CHECK_HOSTNAME" (toString $sec.tls.checkHostname) -}}
{{- $_ := set $cfg "KAFKA_SSL_MINIMUM_VERSION" (toString $sec.tls.minimumVersion) -}}
{{- if and $sec.tls.existingSecret $sec.tls.caKey -}}
{{- $_ := set $cfg "KAFKA_SSL_CAFILE" "/etc/fleetpulse/kafka-tls/ca.crt" -}}
{{- end -}}
{{- if and $sec.tls.existingSecret $sec.tls.certKey -}}
{{- $_ := set $cfg "KAFKA_SSL_CERTFILE" "/etc/fleetpulse/kafka-tls/tls.crt" -}}
{{- $_ := set $cfg "KAFKA_SSL_KEYFILE" "/etc/fleetpulse/kafka-tls/tls.key" -}}
{{- end -}}
{{- end -}}
{{- include "fleetpulse.validateEmail" . -}}
{{- $mail := .Values.email -}}
{{- /* Without the worker nothing would ever empty the queue. */ -}}
{{- $_ := set $cfg "NOTIFICATIONS_ENABLED" (toString .Values.notificationWorker.enabled) -}}
{{- $_ := set $cfg "EMAIL_PROVIDER" (toString $mail.provider) -}}
{{- if ne (toString $mail.provider) "disabled" -}}
{{- $_ := set $cfg "EMAIL_FROM_ADDRESS" (toString $mail.fromAddress) -}}
{{- $_ := set $cfg "EMAIL_FROM_NAME" (toString $mail.fromName) -}}
{{- end -}}
{{- if eq (toString $mail.provider) "capture" -}}
{{- $_ := set $cfg "EMAIL_CAPTURE_DIR" "/tmp/mail" -}}
{{- end -}}
{{- if eq (toString $mail.provider) "smtp" -}}
{{- $_ := set $cfg "SMTP_HOST" (toString $mail.smtp.host) -}}
{{- $_ := set $cfg "SMTP_PORT" (toString (int $mail.smtp.port)) -}}
{{- $_ := set $cfg "SMTP_SECURITY" (toString $mail.smtp.security) -}}
{{- end -}}
{{- if $mail.publicUrl -}}
{{- $_ := set $cfg "APP_PUBLIC_URL" (toString $mail.publicUrl) -}}
{{- else if .Values.ingress.enabled -}}
{{- $_ := set $cfg "APP_PUBLIC_URL" (printf "%s://%s" (ternary "https" "http" (not (empty .Values.ingress.tls.secretName))) .Values.ingress.host) -}}
{{- end -}}
{{- include "fleetpulse.validateIngress" . -}}
{{- include "fleetpulse.validateDatabase" . -}}
{{- $_ := set $cfg "WORKER_METRICS_HOST" "0.0.0.0" -}}
{{- $_ := set $cfg "TRACING_ENABLED" (toString .Values.tracing.enabled) -}}
{{- $_ := set $cfg "OTEL_TRACES_SAMPLER_RATIO" (toString .Values.tracing.samplerRatio) -}}
{{- if .Values.tracing.otlpEndpoint -}}
{{- $_ := set $cfg "OTEL_EXPORTER_OTLP_ENDPOINT" (toString .Values.tracing.otlpEndpoint) -}}
{{- end -}}
{{- $_ := set $cfg "RETENTION_ENABLED" (toString .Values.retention.enabled) -}}
{{- if eq .Values.kafka.gpsConsumerGroupId .Values.kafka.evaluationConsumerGroupId -}}
{{- fail "kafka.gpsConsumerGroupId and kafka.evaluationConsumerGroupId must differ: a shared group would split events between the two workers" -}}
{{- end -}}
{{- if and (include "fleetpulse.deployed" .) (has "*" (splitList "," (get $cfg "ALLOWED_HOSTS" | default "*" | nospace))) -}}
{{- fail "config.ALLOWED_HOSTS must list explicit hosts (no '*') when APP_ENV is staging or production" -}}
{{- end -}}
{{- /*
Prometheus discovers API pods by IP, and the API's TrustedHost middleware
rejects IP literals. Each pod also has a stable cluster DNS name,
<a-b-c-d>.<namespace>.pod.<clusterDomain>; the chart adds the wildcard for the
release namespace only, so Prometheus can scrape every replica under that name
(see deploy/prometheus/). Nothing outside the cluster resolves these names;
"*" lists are left untouched.
*/ -}}
{{- $hosts := splitList "," (get $cfg "ALLOWED_HOSTS" | default "*" | nospace) -}}
{{- /* The API sees the public host name in requests through the ingress. */ -}}
{{- if and .Values.ingress.enabled (not (has "*" $hosts)) (not (has .Values.ingress.host $hosts)) -}}
{{- $hosts = append $hosts .Values.ingress.host -}}
{{- $_ := set $cfg "ALLOWED_HOSTS" (join "," $hosts) -}}
{{- end -}}
{{- if and .Values.metrics.allowPodDnsHosts (not (has "*" $hosts)) -}}
{{- $podHosts := printf "*.%s.pod.%s" .Release.Namespace (.Values.clusterDomain | default "cluster.local") -}}
{{- if not (has $podHosts $hosts) -}}
{{- $_ := set $cfg "ALLOWED_HOSTS" (join "," (append $hosts $podHosts)) -}}
{{- end -}}
{{- end -}}
{{- if and .Values.tracing.enabled (not .Values.tracing.otlpEndpoint) -}}
{{- fail "tracing.enabled requires tracing.otlpEndpoint" -}}
{{- end -}}
{{- toYaml $cfg -}}
{{- end -}}

{{/*
Kafka security / durability rules. Mirrors the application's own validation
(app/core/config.py) so a broken combination fails at `helm template` time.
*/}}
{{- define "fleetpulse.validateKafka" -}}
{{- $k := .Values.kafka -}}
{{- $sec := $k.security -}}
{{- $protocol := upper (toString $sec.protocol) -}}
{{- $env := lower (toString (.Values.config.APP_ENV | default "development")) -}}
{{- if not (has $protocol (list "PLAINTEXT" "SSL" "SASL_SSL" "SASL_PLAINTEXT")) -}}
{{- fail (printf "kafka.security.protocol %q is not one of PLAINTEXT, SSL, SASL_SSL, SASL_PLAINTEXT" $sec.protocol) -}}
{{- end -}}
{{- if and (eq $protocol "PLAINTEXT") (has $env (list "staging" "production")) (not $sec.allowPlaintext) -}}
{{- fail "kafka.security.protocol=PLAINTEXT is refused in staging/production: use SASL_SSL (or SSL), or set kafka.security.allowPlaintext=true for a network that already encrypts and authenticates broker traffic" -}}
{{- end -}}
{{- $mechanism := upper (toString $sec.sasl.mechanism) -}}
{{- if hasPrefix "SASL_" $protocol -}}
{{- if not (has $mechanism (list "PLAIN" "SCRAM-SHA-256" "SCRAM-SHA-512")) -}}
{{- fail (printf "kafka.security.protocol=%s requires kafka.security.sasl.mechanism (PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512)" $protocol) -}}
{{- end -}}
{{- if and (eq $protocol "SASL_PLAINTEXT") (eq $mechanism "PLAIN") -}}
{{- fail "SASL PLAIN over SASL_PLAINTEXT sends the password unencrypted: use SASL_SSL or a SCRAM mechanism" -}}
{{- end -}}
{{- if not $sec.sasl.existingSecret -}}
{{- fail "kafka.security.sasl.existingSecret is required for SASL: the password is only ever read from a Secret" -}}
{{- end -}}
{{- if not (or $sec.sasl.username $sec.sasl.usernameKey) -}}
{{- fail "kafka.security.sasl.username or kafka.security.sasl.usernameKey is required for SASL" -}}
{{- end -}}
{{- if and $sec.sasl.username $sec.sasl.usernameKey -}}
{{- fail "kafka.security.sasl.username and usernameKey are mutually exclusive" -}}
{{- end -}}
{{- else if or $mechanism $sec.sasl.existingSecret $sec.sasl.username $sec.sasl.usernameKey -}}
{{- fail (printf "kafka.security.sasl.* is set but kafka.security.protocol=%s does not use SASL" $protocol) -}}
{{- end -}}
{{- $tls := $sec.tls -}}
{{- if has $protocol (list "SSL" "SASL_SSL") -}}
{{- if ne (not $tls.certKey) (not $tls.keyKey) -}}
{{- fail "kafka.security.tls.certKey and keyKey must be set together (mutual TLS)" -}}
{{- end -}}
{{- if and (or $tls.certKey $tls.keyKey) (not $tls.existingSecret) -}}
{{- fail "kafka.security.tls.certKey/keyKey require kafka.security.tls.existingSecret" -}}
{{- end -}}
{{- if ne (not $tls.keyPasswordSecret) (not $tls.keyPasswordKey) -}}
{{- fail "kafka.security.tls.keyPasswordSecret and keyPasswordKey must be set together" -}}
{{- end -}}
{{- if and $tls.keyPasswordSecret (not $tls.keyKey) -}}
{{- fail "kafka.security.tls.keyPasswordSecret requires a client key (keyKey)" -}}
{{- end -}}
{{- if not (has (toString $tls.minimumVersion) (list "TLSv1.3" "TLSv1.2")) -}}
{{- fail "kafka.security.tls.minimumVersion must be TLSv1.3 or TLSv1.2" -}}
{{- end -}}
{{- if and (not $tls.checkHostname) (has $env (list "staging" "production")) -}}
{{- fail "kafka.security.tls.checkHostname=false is refused in staging/production" -}}
{{- end -}}
{{- else if or $tls.existingSecret $tls.certKey $tls.keyKey $tls.keyPasswordSecret -}}
{{- fail (printf "kafka.security.tls.* is set but kafka.security.protocol=%s does not use TLS" $protocol) -}}
{{- end -}}
{{- if gt (int $k.minInsyncReplicas) (int $k.gpsReplicationFactor) -}}
{{- fail (printf "kafka.minInsyncReplicas (%d) cannot exceed kafka.gpsReplicationFactor (%d): every acks=all write would be refused" (int $k.minInsyncReplicas) (int $k.gpsReplicationFactor)) -}}
{{- end -}}
{{- if lt (int $k.minInsyncReplicas) 1 -}}
{{- fail "kafka.minInsyncReplicas must be at least 1" -}}
{{- end -}}
{{- if not (has (toString $k.topicConfigMode) (list "reconcile" "verify")) -}}
{{- fail "kafka.topicConfigMode must be reconcile or verify" -}}
{{- end -}}
{{- if lt (int64 $k.gpsRetentionMs) 3600000 -}}
{{- fail "kafka.gpsRetentionMs must be at least 3600000 (1 hour)" -}}
{{- end -}}
{{- if lt (int64 $k.dlqRetentionMs) 86400000 -}}
{{- fail "kafka.dlqRetentionMs must be at least 86400000 (1 day)" -}}
{{- end -}}
{{- end -}}

{{/* E-mail rules; mirrors app/core/config.py (_validate_email). */}}
{{- define "fleetpulse.validateEmail" -}}
{{- $mail := .Values.email -}}
{{- $provider := toString $mail.provider -}}
{{- $deployed := has (lower (toString (.Values.config.APP_ENV | default "development"))) (list "staging" "production") -}}
{{- if not (has $provider (list "disabled" "capture" "smtp")) -}}
{{- fail (printf "email.provider %q is not one of disabled, capture, smtp" $provider) -}}
{{- end -}}
{{- if and (eq $provider "capture") $deployed -}}
{{- fail "email.provider=capture sends nothing: it is refused in staging/production" -}}
{{- end -}}
{{- if ne $provider "disabled" -}}
{{- if not $mail.fromAddress -}}{{- fail "email.fromAddress is required when e-mail is enabled" -}}{{- end -}}
{{- if not .Values.notificationWorker.enabled -}}
{{- fail "email.provider needs notificationWorker.enabled=true: only that worker sends e-mail" -}}
{{- end -}}
{{- end -}}
{{- if eq $provider "smtp" -}}
{{- $smtp := $mail.smtp -}}
{{- if not $smtp.host -}}{{- fail "email.smtp.host is required for email.provider=smtp" -}}{{- end -}}
{{- if not (has (toString $smtp.security) (list "starttls" "tls" "none")) -}}
{{- fail "email.smtp.security must be starttls, tls or none" -}}
{{- end -}}
{{- if and (eq (toString $smtp.security) "none") (or $deployed $smtp.existingSecret) -}}
{{- fail "email.smtp.security=none sends messages and credentials unencrypted" -}}
{{- end -}}
{{- if and $smtp.existingSecret (not (or $smtp.username $smtp.usernameKey)) -}}
{{- fail "email.smtp.username or usernameKey is required with email.smtp.existingSecret" -}}
{{- end -}}
{{- if and (or $smtp.username $smtp.usernameKey) (not $smtp.existingSecret) -}}
{{- fail "email.smtp.existingSecret is required with a username: the password is only ever read from a Secret" -}}
{{- end -}}
{{- if and $smtp.username $smtp.usernameKey -}}
{{- fail "email.smtp.username and usernameKey are mutually exclusive" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* SMTP credentials: for the notification worker only, as Secret references. */}}
{{- define "fleetpulse.smtpSecretEnv" -}}
{{- $smtp := .Values.email.smtp -}}
{{- if and (eq (toString .Values.email.provider) "smtp") $smtp.existingSecret }}
- name: SMTP_USERNAME
  {{- if $smtp.usernameKey }}
  valueFrom:
    secretKeyRef:
      name: {{ $smtp.existingSecret }}
      key: {{ $smtp.usernameKey }}
  {{- else }}
  value: {{ $smtp.username | quote }}
  {{- end }}
- name: SMTP_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ $smtp.existingSecret }}
      key: {{ $smtp.passwordKey | default "password" }}
{{- end }}
{{- end -}}

{{/* "true" when a component talks to Kafka (receives credentials/TLS material). */}}
{{- define "fleetpulse.usesKafka" -}}
{{- if has "kafka" (.def.deps | default list) -}}true{{- end -}}
{{- end -}}

{{/*
Kafka credential env entries (Secret references only).
Args: dict "root" $ "c" <component values> "name" <component key>.
A component's optional `kafkaSasl` (own principal, least privilege) replaces
kafka.security.sasl for that component only; explicit env wins over the
ConfigMap's shared KAFKA_SASL_USERNAME.
*/}}
{{- define "fleetpulse.kafkaSecretEnv" -}}
{{- $sec := .root.Values.kafka.security -}}
{{- $sasl := $sec.sasl -}}
{{- $own := dig "kafkaSasl" dict (.c | default dict) -}}
{{- if $own.existingSecret -}}
{{- if not (or $own.username $own.usernameKey) -}}
{{- fail (printf "%s.kafkaSasl.username or usernameKey is required with %s.kafkaSasl.existingSecret" .name .name) -}}
{{- end -}}
{{- $sasl = $own -}}
{{- else if or $own.username $own.usernameKey -}}
{{- fail (printf "%s.kafkaSasl.existingSecret is required with a username" .name) -}}
{{- end -}}
{{- if hasPrefix "SASL_" (upper $sec.protocol) }}
- name: KAFKA_SASL_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ $sasl.existingSecret }}
      key: {{ $sasl.passwordKey | default "password" }}
{{- if $sasl.usernameKey }}
- name: KAFKA_SASL_USERNAME
  valueFrom:
    secretKeyRef:
      name: {{ $sasl.existingSecret }}
      key: {{ $sasl.usernameKey }}
{{- else if $own.existingSecret }}
- name: KAFKA_SASL_USERNAME
  value: {{ $own.username | quote }}
{{- end }}
{{- end }}
{{- if and (has (upper $sec.protocol) (list "SSL" "SASL_SSL")) $sec.tls.keyPasswordSecret }}
- name: KAFKA_SSL_KEY_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ $sec.tls.keyPasswordSecret }}
      key: {{ $sec.tls.keyPasswordKey }}
{{- end }}
{{- end -}}

{{/* "true" when Kafka pods mount the TLS Secret. */}}
{{- define "fleetpulse.kafkaTlsMounted" -}}
{{- $sec := .Values.kafka.security -}}
{{- if and (has (upper $sec.protocol) (list "SSL" "SASL_SSL")) $sec.tls.existingSecret -}}true{{- end -}}
{{- end -}}

{{- define "fleetpulse.kafkaTlsVolume" -}}
{{- $tls := .Values.kafka.security.tls -}}
- name: kafka-tls
  secret:
    secretName: {{ $tls.existingSecret }}
    # Group-readable for the pod's fsGroup only; mounted read-only.
    defaultMode: 0440
    items:
      {{- if $tls.caKey }}
      - key: {{ $tls.caKey }}
        path: ca.crt
      {{- end }}
      {{- if $tls.certKey }}
      - key: {{ $tls.certKey }}
        path: tls.crt
      - key: {{ $tls.keyKey }}
        path: tls.key
      {{- end }}
{{- end -}}

{{/* Host header for API probes ("" = none). */}}
{{- define "fleetpulse.apiProbeHost" -}}
{{- if .Values.api.probeHostHeader -}}
{{- .Values.api.probeHostHeader -}}
{{- else -}}
{{- $hosts := splitList "," (.Values.config.ALLOWED_HOSTS | default "*" | toString | nospace) -}}
{{- $first := first $hosts -}}
{{- if and (not (has "*" $hosts)) (not (hasPrefix "*" $first)) -}}{{ $first }}{{- end -}}
{{- end -}}
{{- end -}}

{{/* ======================================================================
Pod building blocks (shared by Deployments and the migration Job)
====================================================================== */}}

{{/* envFrom + explicit required Secret keys. Args: dict "root" $ "configMap" bool */}}
{{- define "fleetpulse.envFrom" -}}
envFrom:
  {{- if .configMap }}
  - configMapRef:
      name: {{ include "fleetpulse.configMapName" .root }}
  {{- end }}
  - secretRef:
      name: {{ include "fleetpulse.secretName" .root }}
{{- end -}}

{{- define "fleetpulse.secretEnv" -}}
{{- $secret := include "fleetpulse.secretName" .root -}}
{{- range .root.Values.secret.requiredKeys }}
- name: {{ . }}
  valueFrom:
    secretKeyRef:
      name: {{ $secret }}
      key: {{ . }}
{{- end }}
{{- end -}}

{{- define "fleetpulse.tmpVolumeMount" -}}
- name: tmp
  mountPath: /tmp
{{- end -}}

{{- define "fleetpulse.tmpVolume" -}}
- name: tmp
  emptyDir:
    sizeLimit: {{ .Values.tmpVolume.sizeLimit }}
{{- end -}}

{{/* One probe. Args: dict "probe" <values> "port" <name> "host" <host or ""> */}}
{{- define "fleetpulse.probe" -}}
httpGet:
  path: {{ .probe.path }}
  port: {{ .port }}
  {{- if .host }}
  httpHeaders:
    - name: Host
      value: {{ .host | quote }}
  {{- end }}
{{- with omit .probe "path" "enabled" }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/*
Complete pod template of one long-running component.
Args: dict "root" $ "def" <def> "c" <effective values>
*/}}
{{- define "fleetpulse.podTemplate" -}}
{{- $root := .root -}}
{{- $def := .def -}}
{{- $c := .c -}}
{{- $portName := include "fleetpulse.componentPortName" . -}}
{{- $port := include "fleetpulse.componentPort" . | int -}}
{{- $host := "" -}}
{{- if eq $def.type "api" }}{{ $host = include "fleetpulse.apiProbeHost" $root }}{{ end -}}
metadata:
  labels:
    {{- include "fleetpulse.componentLabels" (dict "root" $root "name" $def.name) | nindent 4 }}
    {{- with $c.podLabels }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
  annotations:
    checksum/config: {{ include "fleetpulse.configData" $root | sha256sum }}
    {{- if and (include "fleetpulse.usesKafka" (dict "def" $def)) $root.Values.kafka.security.rotationToken }}
    fleetpulse.io/kafka-credentials-rotation: {{ $root.Values.kafka.security.rotationToken | toString | quote }}
    {{- end }}
    {{- if $root.Values.secret.create }}
    checksum/secret: {{ toYaml $root.Values.secret.stringData | sha256sum }}
    {{- end }}
    {{- with $c.podAnnotations }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
spec:
  serviceAccountName: {{ include "fleetpulse.serviceAccountName" $root }}
  automountServiceAccountToken: false
  # No *_SERVICE_HOST/*_PORT variables: settings come only from ConfigMap/Secret.
  enableServiceLinks: false
  {{- with $root.Values.imagePullSecrets }}
  imagePullSecrets:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  securityContext:
    {{- toYaml $root.Values.podSecurityContext | nindent 4 }}
  terminationGracePeriodSeconds: {{ $c.terminationGracePeriodSeconds }}
  containers:
    - name: {{ $def.name }}
      image: {{ include "fleetpulse.image" $root }}
      imagePullPolicy: {{ $root.Values.image.pullPolicy }}
      command:
        {{- toYaml $c.command | nindent 8 }}
      args:
        {{- with $c.args }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- if eq $def.type "api" }}
        - --port
        - {{ $port | quote }}
        # Forwarded headers are trusted only by the app (TRUSTED_PROXY_CIDRS).
        - --no-proxy-headers
        {{- else }}
        - --metrics-port
        - {{ $port | quote }}
        {{- end }}
      ports:
        - name: {{ $portName }}
          containerPort: {{ $port }}
          protocol: TCP
      {{- include "fleetpulse.envFrom" (dict "root" $root "configMap" true) | nindent 6 }}
      env:
        {{- include "fleetpulse.secretEnv" (dict "root" $root) | trim | nindent 8 }}
        {{- if include "fleetpulse.usesKafka" (dict "def" $def) }}
        {{- with include "fleetpulse.kafkaSecretEnv" (dict "root" $root "c" $c "name" $def.key) | trim }}
        {{- . | nindent 8 }}
        {{- end }}
        {{- end }}
        {{- if eq $def.name "notification-worker" }}
        {{- with include "fleetpulse.smtpSecretEnv" $root | trim }}
        {{- . | nindent 8 }}
        {{- end }}
        {{- end }}
        - name: FLEETPULSE_COMPONENT
          value: {{ $def.name | quote }}
        {{- if $root.Values.tracing.enabled }}
        - name: OTEL_SERVICE_NAME
          value: {{ printf "%s-%s" $root.Values.tracing.serviceName $def.name | quote }}
        {{- end }}
        {{- if eq $def.type "worker" }}
        - name: WORKER_METRICS_PORT
          value: {{ $port | quote }}
        {{- with $c.dbPool }}
        - name: DB_POOL_SIZE
          value: {{ int .size | quote }}
        - name: DB_MAX_OVERFLOW
          value: {{ int .maxOverflow | quote }}
        {{- end }}
        {{- end }}
        {{- if eq $def.name "alert-monitor" }}
        - name: ALERT_MONITOR_FLEET_SCOPE
          value: {{ dig "scope" "fleet" false $c | toString | quote }}
        - name: ALERT_MONITOR_VEHICLE_IDS
          value: {{ dig "scope" "vehicleIds" "" $c | toString | quote }}
        {{- end }}
        {{- with $c.extraEnv }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      {{- with $c.probes }}
      {{- if and .startup (ne (toString (dig "enabled" true .startup)) "false") }}
      startupProbe:
        {{- include "fleetpulse.probe" (dict "probe" .startup "port" $portName "host" $host) | nindent 8 }}
      {{- end }}
      {{- if and .liveness (ne (toString (dig "enabled" true .liveness)) "false") }}
      livenessProbe:
        {{- include "fleetpulse.probe" (dict "probe" .liveness "port" $portName "host" $host) | nindent 8 }}
      {{- end }}
      {{- if and .readiness (ne (toString (dig "enabled" true .readiness)) "false") }}
      readinessProbe:
        {{- include "fleetpulse.probe" (dict "probe" .readiness "port" $portName "host" $host) | nindent 8 }}
      {{- end }}
      {{- end }}
      {{- if and (eq $def.type "api") $c.preStopSleepSeconds }}
      lifecycle:
        preStop:
          exec:
            command: ["sleep", {{ $c.preStopSleepSeconds | toString | quote }}]
      {{- end }}
      resources:
        {{- toYaml $c.resources | nindent 8 }}
      securityContext:
        {{- toYaml $root.Values.containerSecurityContext | nindent 8 }}
      volumeMounts:
        {{- include "fleetpulse.tmpVolumeMount" $root | nindent 8 }}
        {{- if and (include "fleetpulse.usesKafka" (dict "def" $def)) (include "fleetpulse.kafkaTlsMounted" $root) }}
        - name: kafka-tls
          mountPath: /etc/fleetpulse/kafka-tls
          readOnly: true
        {{- end }}
  volumes:
    {{- include "fleetpulse.tmpVolume" $root | nindent 4 }}
    {{- if and (include "fleetpulse.usesKafka" (dict "def" $def)) (include "fleetpulse.kafkaTlsMounted" $root) }}
    {{- include "fleetpulse.kafkaTlsVolume" $root | nindent 4 }}
    {{- end }}
  {{- with $c.nodeSelector }}
  nodeSelector:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with $c.tolerations }}
  tolerations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with $c.affinity }}
  affinity:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- if and $c.topologySpread $c.topologySpread.enabled }}
  topologySpreadConstraints:
    - maxSkew: {{ $c.topologySpread.maxSkew | default 1 }}
      topologyKey: {{ $c.topologySpread.topologyKey | default "kubernetes.io/hostname" }}
      whenUnsatisfiable: {{ $c.topologySpread.whenUnsatisfiable | default "ScheduleAnyway" }}
      labelSelector:
        matchLabels:
          {{- include "fleetpulse.componentSelectorLabels" (dict "root" $root "name" $def.name) | nindent 10 }}
  {{- end }}
{{- end -}}


{{/*
Most API processes that can run at once: replicas plus the rolling-update
surge. Used as RATE_LIMIT_FALLBACK_REPLICAS so the per-process budgets used
while Redis is unavailable add up to the configured limit. A percentage surge
is rounded up, as Kubernetes does.
*/}}
{{- define "fleetpulse.apiMaxProcesses" -}}
{{- $replicas := int .Values.api.replicaCount -}}
{{- $surge := 0 -}}
{{- $rolling := dig "strategy" "rollingUpdate" "maxSurge" 0 .Values.api -}}
{{- if kindIs "string" $rolling -}}
{{- $pct := int (trimSuffix "%" $rolling) -}}
{{- $surge = div (add (mul $replicas $pct) 99) 100 -}}
{{- else -}}
{{- $surge = int $rolling -}}
{{- end -}}
{{- max 1 (add $replicas $surge) -}}
{{- end -}}
