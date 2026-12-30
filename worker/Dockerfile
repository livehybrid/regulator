# syntax=docker/dockerfile:1
# Build from the repo root: docker buildx build -f worker/Dockerfile -t regulator-worker .
#
# Ubuntu 24.04 rather than python:3.12-slim. The slim image is Debian, which
# leaves dozens of its high-severity CVEs unfixed; Ubuntu's own Python 3.12 and
# libraries scan with none outstanding. Same user, paths and entrypoint as before.
ARG BASE=ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09

# ------------------------------------------------------------- python deps
# pip builds the venv here and does not reach the runtime image.
FROM ${BASE} AS deps
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv \
 && rm -rf /var/lib/apt/lists/*

COPY worker/requirements.txt /tmp/req/requirements.txt
RUN python3 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir -r /tmp/req/requirements.txt \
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

RUN useradd --create-home --uid 10011 --shell /usr/sbin/nologin regulator

WORKDIR /app

COPY --from=deps /opt/venv /opt/venv

COPY worker/regulator_agent /app/regulator_agent

# The built-in scenario library ships inside the image on purpose. A worker is
# scheduled onto whatever node has capacity, often with no git credentials and
# sometimes with no egress to the control plane's git remote at all, so a cold
# start that had to fetch its scenarios would be a cold start that fails. Runs
# that use a custom library still override the directory at run time; this copy
# is the floor that guarantees the image alone is runnable.
COPY scenarios /app/scenarios
ENV REG_BUILTIN_SCENARIOS_DIR=/app/scenarios

ENV PYTHONPATH=/app

# Numeric, so Kubernetes' runAsNonRoot can verify it. Same uid as before.
USER 10011:10011

# Exec form, no shell. A shell between PID 1 and the agent swallows SIGTERM,
# which turns an orderly drain (finish the in-flight search, post the final
# result) into a 10 s wait and a SIGKILL that loses the run's tail latencies.
ENTRYPOINT ["python", "-m", "regulator_agent"]
