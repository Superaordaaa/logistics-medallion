FROM apache/airflow:2.10.5-python3.11

# dbt di venv terpisah biar dependency-nya nggak bentrok sama Airflow
USER root
RUN python -m venv /opt/dbt_venv \
 && /opt/dbt_venv/bin/pip install --no-cache-dir \
      "dbt-core~=1.9.0" "dbt-postgres~=1.9.0" "dbt-bigquery~=1.9.0" \
 && chown -R airflow:0 /opt/dbt_venv

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
