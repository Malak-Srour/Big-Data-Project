# Pipeline image: Python 3.11 + Java 17 + PySpark 3.5 (local mode).
# Used for ingestion, Spark processing, MongoDB loading and tests.
# Debian bookworm is used because it still ships OpenJDK 17 (trixie ships 21).
FROM python:3.11.18-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Java 17 runtime for Spark, plus procps (`ps`, needed by Spark's launch scripts).
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 # Stable, architecture-independent JAVA_HOME (amd64 and arm64 paths differ)
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

ENV JAVA_HOME=/opt/java \
    PYSPARK_PYTHON=python3 \
    PYTHONPATH=/workspace

COPY requirements-pipeline.txt /tmp/requirements-pipeline.txt
RUN pip install -r /tmp/requirements-pipeline.txt

# The repository is bind-mounted here by docker-compose.
WORKDIR /workspace

CMD ["sleep", "infinity"]
