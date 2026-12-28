# One definition for the Python services (docker-compose.yml, profile `app`): SERVICE is producer,
# processor, scorer or api. Each image installs only its own workspace member and dependencies,
# at the versions in uv.lock. Build context: the repository root (see .dockerignore).
FROM ghcr.io/astral-sh/uv:0.9.10 AS uv

FROM python:3.12-slim AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1
WORKDIR /app
ARG SERVICE
# Third-party packages first: this layer is reused until a manifest or the lock changes. The cache
# mount shares the downloads between the four images and stays out of them.
COPY pyproject.toml uv.lock ./
COPY packages/iip_core/pyproject.toml packages/iip_core/
COPY packages/iip_dataset/pyproject.toml packages/iip_dataset/
COPY services/producer/pyproject.toml services/producer/
COPY services/processor/pyproject.toml services/processor/
COPY services/scorer/pyproject.toml services/scorer/
COPY services/api/pyproject.toml services/api/
COPY services/pipeline/pyproject.toml services/pipeline/
COPY ml/pyproject.toml ml/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-workspace --package "iip-${SERVICE}"
COPY packages packages
COPY services services
COPY ml ml
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable --package "iip-${SERVICE}"

FROM python:3.12-slim
ARG SERVICE
RUN useradd --system --uid 10001 --no-create-home --home-dir /tmp iip
WORKDIR /app
COPY --from=build /app/.venv /app/.venv
RUN ln -s "/app/.venv/bin/iip-${SERVICE}" /usr/local/bin/iip-service
ENV PATH=/app/.venv/bin:$PATH
USER iip
ENTRYPOINT ["iip-service"]
