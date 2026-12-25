#!/usr/bin/env bash
# Starts the image as it should run in production and checks what it answers.
#
#   bash frontend/docker/check.sh <image>
set -euo pipefail

image="$1"
name="fleetpulse-web-check-$$"
api="fleetpulse-web-check-api-$$"
network="fleetpulse-web-check-$$"
port="${CHECK_PORT:-18080}"
base="http://127.0.0.1:${port}"

cleanup() {
  docker rm -f "${name}" "${api}" >/dev/null 2>&1 || true
  docker network rm "${network}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

fail() {
  echo "FAILED: $1" >&2
  docker logs "${name}" 2>&1 | tail -20 >&2 || true
  exit 1
}

user="$(docker image inspect "${image}" --format '{{.Config.User}}')"
[[ -n "${user}" && "${user%%:*}" != "root" && "${user%%:*}" != "0" ]] || fail "runs as root"

# In place of the API: a server that answers with the headers it was sent.
docker network create "${network}" >/dev/null
docker run -d --name "${api}" --network "${network}" --entrypoint sh "${image}" -c \
  'printf "server { listen 8000; default_type application/json; location / { return 200 \"\$request_uri \$http_x_forwarded_for \$http_host \$http_x_forwarded_proto\"; } }" > /etc/nginx/conf.d/default.conf && exec nginx -g "daemon off;"' \
  >/dev/null
docker run -d --name "${name}" --network "${network}" -p "127.0.0.1:${port}:8080" \
  --read-only --tmpfs /tmp --tmpfs /etc/nginx/conf.d:uid=101,gid=101 \
  --cap-drop ALL --security-opt no-new-privileges \
  -e "FLEETPULSE_API_URL=http://${api}:8000" -e "MAP_TILE_ORIGIN=https://tiles.example.test" \
  "${image}" >/dev/null

for _ in $(seq 1 30); do
  curl -fsS "${base}/healthz" >/dev/null 2>&1 && break
  sleep 1
done
curl -fsS "${base}/healthz" >/dev/null || fail "does not start"

page="$(curl -fsSi "${base}/vehicles/any/address")"
grep -q '<div id="root">' <<<"${page}" || fail "a deep link does not open the application"
grep -qi "^content-security-policy: default-src 'none'; script-src 'self'" <<<"${page}" || fail "no content security policy"
grep -qi "tiles.example.test" <<<"${page}" || fail "the tile origin is not in the policy"
grep -qi "^strict-transport-security" <<<"${page}" && fail "promises HTTPS over plain HTTP"
curl -fsSI -H "X-Forwarded-Proto: https" "${base}/" | grep -qi "^strict-transport-security: max-age=31536000" ||
  fail "browsers are not told to stay on HTTPS"
grep -qi "^x-content-type-options: nosniff" <<<"${page}" || fail "no nosniff"
grep -qi "^cache-control: no-cache" <<<"${page}" || fail "the page would be cached"

script="$(grep -o '/assets/[^"]*\.js' <<<"${page}" | head -1)"
curl -fsSI "${base}${script}" | grep -qi "^cache-control: max-age=31536000" || fail "assets are not cached"
[[ "$(curl -s -o /dev/null -w '%{http_code}' "${base}/assets/gone.js")" == 404 ]] || fail "a missing asset is not a 404"
curl -fsS "${base}/config.json" | grep -q '"mapTiles": null' || fail "a third party's tiles by default"

answer="$(curl -fsS "${base}/api/v1/roles?x=1")"
grep -q "^/api/v1/roles?x=1 [0-9.]* 127.0.0.1:${port} http$" <<<"${answer}" || fail "the API was asked: ${answer}"
answer="$(curl -fsS -H "X-Forwarded-Proto: https" "${base}/api/v1/roles")"
grep -q " https$" <<<"${answer}" || fail "the scheme of the ingress is lost: ${answer}"

echo "${image}: ok"
