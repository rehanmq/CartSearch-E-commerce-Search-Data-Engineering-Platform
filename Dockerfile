FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1 \
    SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=python3 \
    FASTEMBED_CACHE_PATH=/models HF_HOME=/models/hf \
    OMP_NUM_THREADS=2 OPENBLAS_NUM_THREADS=1 PREFECT_SERVER_ANALYTICS_ENABLED=false
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless ca-certificates libgomp1 procps tini bash \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt && pip check
RUN useradd --create-home --uid 10001 search && mkdir -p /lake /models /state \
    && chown search:search /lake /models /state /app
COPY --chown=search:search cartsearch/ cartsearch/
COPY --chown=search:search tests/ tests/
COPY --chown=search:search pyproject.toml .
USER search
ENTRYPOINT ["/usr/bin/tini","--"]
CMD ["python","-m","cartsearch.pipeline"]
