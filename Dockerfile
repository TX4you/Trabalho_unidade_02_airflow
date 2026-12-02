FROM apache/airflow:2.10.5-python3.12

ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.12
ARG CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

USER airflow

COPY --chown=airflow:0 requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir \
    --constraint "${CONSTRAINT_URL}" \
    -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt
