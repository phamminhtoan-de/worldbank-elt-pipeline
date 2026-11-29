FROM apache/airflow:3.4.0-python3.12

USER root
RUN mkdir -p /opt/venvs && chown -R airflow:root /opt/venvs

USER airflow
COPY requirements.txt /tmp/requirements.txt

RUN python -m venv /opt/venvs/pipeline \
    && /opt/venvs/pipeline/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/venvs/pipeline/bin/pip install --no-cache-dir \
        -r /tmp/requirements.txt \
        "dbt-core==1.12.7" \
        "dbt-postgres==1.11.0"
