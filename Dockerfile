# ==============================================================================
# Multi-Stage Dockerfile: React (Vite + Tailwind) -> FastAPI + PostgreSQL Client
# Toi uu cho Azure VM-2 (Standard_B2als_v2, 4 GiB RAM) & non-root Least Privilege
# ==============================================================================

# --- Stage 1: Build React SPA (cap Node heap 512MB chong OOM tren VM-2) ---
FROM node:20-alpine AS frontend-builder

WORKDIR /ui
ENV NODE_OPTIONS=--max-old-space-size=512

COPY portal_ui/package.json portal_ui/package-lock.json ./
RUN npm ci --no-audit --no-fund

COPY portal_ui/ ./
RUN npm run build

# --- Stage 2: Lightweight Python 3.12 Runtime + pg_dump v17 (tuong thich PG 16) ---
FROM python:3.12-slim-trixie

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MALLOC_ARENA_MAX=2

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends postgresql-client \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY anomaly_detector.py bridge.py consumer.py sensor.py web_lab.py benchmark_experiments.py security_audit_exp9.py enterprise_portal.py ./
COPY portal ./portal
COPY tests/test_pipeline_logic.py ./tests/test_pipeline_logic.py
COPY web_ui ./web_ui
COPY --from=frontend-builder /ui/dist ./portal_ui/dist

# Chay bang tai khoan non-root theo nguyen tac Least Privilege
RUN mkdir -p /app/data/backups /app/mosquitto/certs \
    && useradd --create-home --shell /bin/bash iotuser \
    && chown -R iotuser:iotuser /app

USER iotuser

EXPOSE 8090

CMD ["python", "enterprise_portal.py"]
