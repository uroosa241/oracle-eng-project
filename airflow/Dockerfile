FROM apache/airflow:2.10.5

USER airflow

RUN pip install \
    --no-cache-dir \
    --retries 10 \
    --timeout 180 \
    oracledb==26.2.0 \
    requests==2.34.2 \
    python-dotenv==1.2.4
