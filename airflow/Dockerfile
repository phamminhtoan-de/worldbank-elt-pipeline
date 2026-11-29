FROM apache/airflow:2.10.5-python3.12

USER root
RUN mkdir -p /opt/venvs && chown -R airflow:root /opt/venvs

USER airflow
COPY requirements.txt /tmp/requirements.txt

# Isolated virtualenv for Python ELT + dbt Core so pipeline packages never clash with Airflow
RUN python -m venv /opt/venvs/pipeline \
    && /opt/venvs/pipeline/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/venvs/pipeline/bin/pip install --no-cache-dir \
        -r /tmp/requirements.txt \
        "dbt-core==1.12.7" \
        "dbt-postgres==1.11.0"
