FROM apache/airflow:3.3.2

USER airflow
RUN pip install --no-cache-dir \
    boto3>=1.34 \
    dbt-core>=1.8 \
    dbt-duckdb>=1.8 \
    pyarrow>=16.0 \
    pandas>=2.2 \
    requests>=2.32 \
    python-dotenv>=1.0

COPY --chown=airflow:root ingestion/ /opt/airflow/ingestion/
COPY --chown=airflow:root transform/ /opt/airflow/transform/
COPY --chown=airflow:root drug_safety_watch/ /opt/airflow/drug_safety_watch/
