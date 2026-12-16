FROM apache/airflow:2.10.5-python3.12

USER root

RUN mkdir -p /opt/airflow/db /opt/airflow/reports \
    && chown -R airflow:0 /opt/airflow/db /opt/airflow/reports

USER airflow

RUN pip install --no-cache-dir \
    psycopg2-binary==2.9.10 \
    clickhouse-connect==0.8.15