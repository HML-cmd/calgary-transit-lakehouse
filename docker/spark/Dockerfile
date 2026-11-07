# Local Spark runtime for the Bronze loader and dbt. Versions follow
# Databricks Runtime 15.4 LTS (Python 3.11, Spark 3.5, Delta 3.2) so the same
# code runs there later.
FROM python:3.11.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /bin/uv

# The venv lives outside /workspace so the repo bind mount doesn't hide it.
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/workspace/src \
    SPARK_CONF_DIR=/workspace/docker/spark \
    DBT_PROFILES_DIR=/workspace/dbt

WORKDIR /workspace
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-cache --no-install-project --no-default-groups --group transform

# Resolve the Delta jars at build time so runs don't download them.
COPY docker/spark/spark-defaults.conf /tmp/spark-conf/
RUN SPARK_CONF_DIR=/tmp/spark-conf python -c "from pyspark.sql import SparkSession; SparkSession.builder.getOrCreate().stop()"
