FROM apache/airflow:2.10.4-python3.11

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/dbt_venv \
    && chown -R airflow:root /opt/dbt_venv

USER airflow

RUN pip install --no-cache-dir \
    httpx==0.28.1 \
    tenacity==9.0.0 \
    aiolimiter==1.2.1 \
    pydantic==2.10.6 \
    pydantic-settings==2.7.1 \
    PyYAML==6.0.2 \
    pyarrow==18.1.0 \
    pandas==2.2.3 \
    db-dtypes==1.3.1 \
    scikit-learn==1.6.1 \
    google-cloud-storage==2.19.0 \
    google-cloud-bigquery==3.27.0

RUN python -m venv /opt/dbt_venv \
    && /opt/dbt_venv/bin/pip install --no-cache-dir --upgrade pip==24.3.1 \
    && /opt/dbt_venv/bin/pip install --no-cache-dir dbt-bigquery==1.9.0
