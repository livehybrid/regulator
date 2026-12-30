# syntax=docker/dockerfile:1
# Build from the repo root: docker buildx build -f server/Dockerfile -t regulator .
#
# Two stages. The first compiles the operator console from web/ with Node; the
# second is the image that actually runs, and has no Node, no npm and no
# node_modules in it at all. Only the built bundle crosses between them.
#
# The console is built here rather than committed because a 1.5 MB minified
# artefact in git conflicts on every branch and tells a reviewer nothing. The
# cost is that this image cannot be built without a network the first time;
# the benefit is that the bundle can never be out of step with its sources,
# which is the failure the old committed-HTML arrangement invited.

ARG BASE=ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09

# ----------------------------------------------------------------- ui build
FROM node:20-slim AS ui

WORKDIR /ui

# Dependencies first, and only the manifests, so a change to the console's
# source does not re-download the Splunk component library.
COPY web/package.json web/package-lock.json web/.npmrc ./
RUN npm ci --no-audit --no-fund

COPY web/ ./
# The build writes to ../server/ui, which is outside this WORKDIR by design:
# it is where the control plane looks for the console.
RUN mkdir -p /server/ui && npm run build

# ------------------------------------------------------------- python deps
# Ubuntu 24.04 rather than python:3.12-slim. The slim image is Debian, which
# leaves dozens of its high-severity CVEs unfixed; Ubuntu's own Python 3.12 and
# libraries scan with none outstanding. pip builds the venv here and does not
# reach the runtime image.
FROM ${BASE} AS deps
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv \
 && rm -rf /var/lib/apt/lists/*

# Both requirement sets: the control plane imports the worker package directly
# rather than shelling out to it, which is what keeps the web UI and the
# command line running identical code.
COPY worker/requirements.txt /tmp/req/worker-requirements.txt
COPY server/requirements.txt /tmp/req/server-requirements.txt
RUN python3 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir -r /tmp/req/worker-requirements.txt -r /tmp/req/server-requirements.txt \
 && /opt/venv/bin/pip uninstall -y pip

# ------------------------------------------------------------------ runtime
FROM ${BASE}
ARG DEBIAN_FRONTEND=noninteractive

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH=/opt/venv/bin:$PATH

# Every OS package to its current fix, and Python. REFRESH is set by CI to the
# ISO week, so this layer is rebuilt at least weekly even from a warm cache.
ARG REFRESH=local
RUN echo "package refresh: ${REFRESH}" \
 && apt-get update \
 && apt-get -y upgrade \
 && apt-get install -y --no-install-recommends python3 ca-certificates \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --uid 10012 --shell /usr/sbin/nologin regulator

WORKDIR /app

COPY --from=deps /opt/venv /opt/venv

COPY worker/regulator_agent /app/regulator_agent
COPY server/regulator_server /app/regulator_server
COPY scenarios /app/scenarios

# The console, from the Node stage. index.html plus one content-hashed bundle
# under assets/; app.py serves the first and mounts the second.
COPY --from=ui /server/ui /app/ui

ENV PYTHONPATH=/app \
    REG_BUILTIN_SCENARIOS_DIR=/app/scenarios \
    REG_DATABASE_URL=sqlite:////data/regulator.db

# The database and any run artefacts live here. Mount a volume, or every run
# and every target disappears when the container is replaced.
RUN mkdir -p /data && chown regulator:regulator /data
VOLUME ["/data"]

EXPOSE 8080

# Numeric, so Kubernetes' runAsNonRoot can verify it. Same uid as before.
USER 10012:10012

# Exec form, no shell: a shell between PID 1 and uvicorn swallows SIGTERM, and
# a control plane that is killed rather than asked to stop leaves runs marked
# running forever.
ENTRYPOINT ["python", "-m", "uvicorn", "regulator_server.app:app", "--host", "0.0.0.0", "--port", "8080"]
