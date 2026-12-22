# syntax=docker/dockerfile:1
#
# FleetPulse container image: one image for the API, every worker and the
# Alembic migration job. The process is chosen by the command (Kubernetes
# `command`/`args`); the default CMD runs the API.
#
#   docker build -t fleetpulse:dev .
#   docker run --rm -p 8000:8000 --env-file <your env file> fleetpulse:dev
#   docker run --rm --env-file <...> fleetpulse:dev python -m app.workers.gps_worker --metrics-port 9100
#   docker run --rm --env-file <...> fleetpulse:dev alembic upgrade head
#
# Dependencies are read from pyproject.toml, so a dependency added there is
# picked up by the next build without editing this file.

ARG PYTHON_IMAGE=python:3.12-slim

# ---------------------------------------------------------------------------
# Builder: resolve and install dependencies plus the package into a venv.
# Nothing from this stage except /opt/venv reaches the runtime image.
# ---------------------------------------------------------------------------
FROM ${PYTHON_IMAGE} AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH

RUN python -m venv /opt/venv

WORKDIR /build

# 1) Runtime dependencies only. This layer depends on pyproject.toml alone, so
#    editing application code does not reinstall every dependency.
COPY pyproject.toml ./
RUN python -c "import tomllib; deps = tomllib.load(open('pyproject.toml', 'rb'))['project']['dependencies']; open('requirements.txt', 'w').write('\n'.join(deps) + '\n')" \
 && pip install --upgrade pip \
 && pip install -r requirements.txt

# 2) The fleetpulse package itself (hatchling, packages=["app"]). README.md is
#    part of the project metadata, so the build needs it; it stays in this stage.
COPY README.md ./
COPY app ./app
RUN pip install --no-deps .

# ---------------------------------------------------------------------------
# Runtime: slim Python, no compilers, no pip cache, non-root numeric user.
# ---------------------------------------------------------------------------
FROM ${PYTHON_IMAGE} AS runtime

ARG APP_UID=10001
ARG APP_GID=10001

LABEL org.opencontainers.image.title="fleetpulse" \
      org.opencontainers.image.description="FleetPulse API, workers and migrations"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH

RUN groupadd --system --gid "${APP_GID}" fleetpulse \
 && useradd --system --uid "${APP_UID}" --gid "${APP_GID}" \
      --home-dir /nonexistent --no-create-home --shell /usr/sbin/nologin fleetpulse

COPY --from=builder /opt/venv /opt/venv

# Alembic runs from /app: alembic.ini uses %(here)s/alembic and env.py imports
# the installed `app` package for settings and model metadata. The image
# carries no .env file; configuration comes from the environment only.
WORKDIR /app
COPY alembic.ini ./
COPY alembic ./alembic

# Numeric UID:GID so Kubernetes `runAsNonRoot` can verify the user without
# resolving names. The application writes nothing to disk, so the root
# filesystem can be mounted read-only.
USER ${APP_UID}:${APP_GID}

EXPOSE 8000

# Kubernetes probes (/health/live, /health/ready) are authoritative; no Docker
# HEALTHCHECK is defined because the same image also runs the workers, which
# serve health on their metrics port instead of 8000.
# --no-proxy-headers: forwarded headers are honoured only by the application,
# from TRUSTED_PROXY_CIDRS (validated settings), so there is one trust decision.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-proxy-headers"]
