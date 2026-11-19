# GTFS-Realtime collector: polls the city's feeds and produces JSON events to
# Redpanda. Source is copied in, so rebuild after changing it.
FROM python:3.11.11-slim-bookworm

COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /bin/uv

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/workspace/src \
    PYTHONUNBUFFERED=1

WORKDIR /workspace
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-cache --no-install-project --no-default-groups
COPY src ./src

CMD ["python", "-m", "gtfs_rt.collect", "--bootstrap-servers", "redpanda-0:9092"]
