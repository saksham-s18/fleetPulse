# syntax=docker/dockerfile:1
#
# The FleetPulse control tower: static files and a reverse proxy for the API, on
# one origin. Browsers never talk to the API directly (it sends no CORS headers).
#
#   docker build -t fleetpulse-web:dev frontend
#   docker run --rm -p 8080:8080 -e FLEETPULSE_API_URL=http://api.internal:8000 fleetpulse-web:dev
#
# Everything about running it: docs/frontend.md.

ARG NODE_IMAGE=node:24-alpine
ARG NGINX_IMAGE=nginxinc/nginx-unprivileged:1.29-alpine

FROM ${NODE_IMAGE} AS builder
WORKDIR /build
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
RUN npm run build

FROM ${NGINX_IMAGE} AS runtime
LABEL org.opencontainers.image.title="fleetpulse-web" \
      org.opencontainers.image.description="FleetPulse control tower"

# FLEETPULSE_API_URL: where the API is, without a trailing slash.
# MAP_TILE_ORIGIN: the origin of map tiles, when config.json names a tile server.
ENV FLEETPULSE_API_URL=http://127.0.0.1:8000 \
    MAP_TILE_ORIGIN= \
    NGINX_ENVSUBST_FILTER=^(FLEETPULSE_API_URL|MAP_TILE_ORIGIN)$

COPY docker/nginx.conf.template /etc/nginx/templates/default.conf.template
COPY --from=builder /build/dist /usr/share/nginx/html
# Without map tiles of a third party; mount another file here to change that.
COPY docker/config.json /usr/share/nginx/html/config.json

USER 101
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s CMD wget -qO /dev/null http://127.0.0.1:8080/healthz || exit 1
