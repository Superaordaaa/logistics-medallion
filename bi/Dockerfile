# Image resmi Superset 4.1 versi lean tidak membawa driver database, jadi psycopg2 dipasang di sini.
# Catatan: Superset 5.x memakai virtualenv di /app/.venv, jadi perintah pip ini perlu disesuaikan kalau upgrade.
FROM apache/superset:4.1.4
USER root
RUN pip install --no-cache-dir "psycopg2-binary==2.9.*"
USER superset
