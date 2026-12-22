# Image job Fase 6: generator + loader + dbt dalam satu container (Cloud Run Jobs, ADR-0004).
# Build dari root repo:  docker build -f job/Dockerfile -t logistics-medallion-job .
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app/include DBT_PROJECT_DIR=/app/dbt/logistics_dwh
WORKDIR /app

COPY job/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

COPY include/ /app/include/
COPY dbt/logistics_dwh/ /app/dbt/logistics_dwh/
# target/ & logs/ hasil build lokal tidak ikut (lihat .dockerignore); dbt deps tidak dipakai

# Cloud Run menjalankan container sebagai user non-root
RUN useradd --create-home --uid 10001 job && mkdir -p /data/landing && chown -R job /app /data
USER job

ENTRYPOINT ["python", "-m", "job.run"]
