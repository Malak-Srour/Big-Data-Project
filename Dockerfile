# Pipeline image: Python 3.11 + Java 17 + PySpark 3.5 (local mode).
# Used for ingestion, Spark processing, MongoDB loading and tests.
# Debian bookworm is used because it still ships OpenJDK 17 (trixie ships 21).
FROM python:3.11.18-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_DEFAULT_TIMEOUT=120 \
    PIP_RETRIES=10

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
# pip's download cache lives in a BuildKit cache mount (not in the image): if a slow
# connection breaks the build, the next try reuses the wheels already downloaded.
RUN --mount=type=cache,target=/root/.cache/pip pip install -r /tmp/requirements-pipeline.txt

# S3A connector so Spark can read/write MinIO (s3a://cfpb/...).
# Versions must match the Hadoop client bundled in PySpark 3.5.9 (Hadoop 3.3.4):
#   hadoop-aws 3.3.4  ->  aws-java-sdk-bundle 1.12.262 (from hadoop-project 3.3.4 pom).
# Baked into pyspark/jars (on Spark's classpath automatically); SHA-1 verified
# against Maven Central, so the build fails if a download is corrupted.
# Downloads are kept in a cache mount, so a retried build does not fetch them again.
RUN --mount=type=cache,target=/root/.cache/jars python - <<'EOF'
import hashlib, os, shutil, urllib.request, pyspark
MAVEN = "https://repo1.maven.org/maven2"
jars = os.path.join(os.path.dirname(pyspark.__file__), "jars")
for url, sha1 in [
    (f"{MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar",
     "a65839fbf1869f81a1632e09f415e586922e4f80"),
    (f"{MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar",
     "02deec3a0ad83d13d032b1812421b23d7a961eea"),
]:
    name = url.rsplit("/", 1)[1]
    cached = os.path.join("/root/.cache/jars", name)
    sha = lambda p: hashlib.sha1(open(p, "rb").read()).hexdigest()
    if not (os.path.exists(cached) and sha(cached) == sha1):
        urllib.request.urlretrieve(url, cached)
    assert sha(cached) == sha1, f"checksum mismatch for {name}: {sha(cached)}"
    dest = os.path.join(jars, name)
    shutil.copyfile(cached, dest)
    print("added", dest)
EOF

# Analysis notebook: charts + a headless runner (`jupyter execute`). Its own layer,
# so changing it never re-installs PySpark.
COPY requirements-notebook.txt /tmp/requirements-notebook.txt
RUN --mount=type=cache,target=/root/.cache/pip pip install -r /tmp/requirements-notebook.txt

# The repository is bind-mounted here by docker-compose.
WORKDIR /workspace

CMD ["sleep", "infinity"]
