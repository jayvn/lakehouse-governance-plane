# syntax=docker/dockerfile:1.7

FROM python:3.12-slim AS builder

ENV PIP_NO_CACHE_DIR=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /build

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY policies ./policies

RUN pip install --upgrade pip && pip install .

FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH"

RUN groupadd --gid 10001 govplane \
    && useradd --uid 10001 --gid 10001 --create-home --shell /sbin/nologin govplane

WORKDIR /app

COPY --from=builder /opt/venv /opt/venv
COPY policies /app/policies

RUN mkdir -p /data/workspace && chown -R govplane:govplane /app /data

USER 10001:10001

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD ["python", "-c", "import governance_plane; print(governance_plane.__version__)"]

ENTRYPOINT ["gov-plane"]
CMD ["--data-dir", "/data/workspace", "--policy", "/app/policies/governance.yaml", "run", "--purpose", "ml_training", "--max-records", "500"]
