# syntax=docker/dockerfile:1
FROM node:22-alpine AS frontend-build
WORKDIR /build/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

FROM python:3.12-slim AS python-build
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_CACHE_DIR=1
WORKDIR /build
COPY pyproject.toml ./
COPY src/ ./src/
COPY migrations/ ./migrations/
RUN python -m pip wheel --wheel-dir /wheels .

FROM python:3.12-slim AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
RUN groupadd --system faultlens && useradd --system --gid faultlens --home-dir /nonexistent --shell /usr/sbin/nologin faultlens
COPY --from=python-build /wheels /wheels
RUN python -m pip install --no-cache-dir --no-index --find-links=/wheels faultlens && rm -rf /wheels
# Build requires the separately verified fixed V4.1 artifact; never fetch it here.
COPY --chown=faultlens:faultlens .local/deepseek-v41/ /opt/faultlens/tokenizer/
COPY --from=frontend-build --chown=faultlens:faultlens /build/frontend/dist/ /usr/local/lib/python3.12/frontend/dist/
COPY --from=python-build --chown=faultlens:faultlens /build/migrations/ /usr/local/migrations/
ENV FAULTLENS_TOKENIZER_PATH=/opt/faultlens/tokenizer
USER faultlens:faultlens
EXPOSE 8000
CMD ["uvicorn", "faultlens.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
