# Dashboard image: Streamlit front-end. Build context is the repository root
# (see docker-compose.yml) so the shared MongoDB helper in database/ is available.
FROM python:3.11.18-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_DEFAULT_TIMEOUT=120 \
    PIP_RETRIES=10 \
    PYTHONPATH=/app \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false

COPY requirements-dashboard.txt /tmp/requirements-dashboard.txt
# pip's download cache lives in a BuildKit cache mount (not in the image): if a slow
# connection breaks the build, the next try reuses the wheels already downloaded.
RUN --mount=type=cache,target=/root/.cache/pip pip install -r /tmp/requirements-dashboard.txt

WORKDIR /app
COPY database/ /app/database/
COPY dashboard/ /app/dashboard/

EXPOSE 8501

HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=5 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://localhost:8501/_stcore/health', timeout=4).status == 200 else 1)"

CMD ["streamlit", "run", "dashboard/app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true"]
