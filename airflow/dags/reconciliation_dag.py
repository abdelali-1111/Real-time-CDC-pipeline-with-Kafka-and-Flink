from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import clickhouse_connect
import psycopg2
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

REPORTS_DIR = Path("/opt/airflow/reports")
REVENUE_TABLE = "ecommerce_analytics.revenue_by_city_1m"
REVENUE_TOLERANCE = Decimal("0.01")


def _utc_datetime(value: Any) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def reconcile(data_interval_start=None, data_interval_end=None, **_context) -> None:
    interval_end = _utc_datetime(data_interval_end)
    interval_start = _utc_datetime(data_interval_start)
    if data_interval_start is None:
        interval_start = interval_end - timedelta(days=1)

    postgres_connection = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )
    try:
        with postgres_connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*), COALESCE(SUM(total_amount), 0)
                FROM public.orders
                WHERE status = 'PAID'
                  AND total_amount > 0
                  AND updated_at >= %s
                  AND updated_at < %s
                """,
                (interval_start, interval_end),
            )
            postgres_orders, postgres_revenue = cursor.fetchone()
    finally:
        postgres_connection.close()

    clickhouse_client = clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        username=os.environ["CLICKHOUSE_USER"],
        password=os.environ["CLICKHOUSE_PASSWORD"],
        database=os.environ.get(
            "CLICKHOUSE_DB", "ecommerce_analytics"
        ),
        connect_timeout=10,
        send_receive_timeout=30,
    )
    try:
        result = clickhouse_client.query(
            f"""
            SELECT
                COALESCE(SUM(order_count), 0),
                COALESCE(SUM(total_revenue), 0)
            FROM {REVENUE_TABLE} FINAL
            WHERE window_start >= toDateTime64({{start:String}}, 3, 'UTC')
              AND window_start < toDateTime64({{end:String}}, 3, 'UTC')
            """,
            parameters={
                "start": interval_start.strftime("%Y-%m-%d %H:%M:%S.%f"),
                "end": interval_end.strftime("%Y-%m-%d %H:%M:%S.%f"),
            },
        )
        clickhouse_orders, clickhouse_revenue = result.result_rows[0]
    finally:
        clickhouse_client.close()

    postgres_revenue = Decimal(str(postgres_revenue))
    clickhouse_revenue = Decimal(str(clickhouse_revenue))
    delta_orders = int(clickhouse_orders) - int(postgres_orders)
    delta_revenue = clickhouse_revenue - postgres_revenue
    status = (
        "PASS"
        if delta_orders == 0 and abs(delta_revenue) <= REVENUE_TOLERANCE
        else "WARN"
    )
    generated_at = datetime.now(timezone.utc)

    report = {
        "generated_at": generated_at.isoformat(),
        "window_start": interval_start.isoformat(),
        "window_end": interval_end.isoformat(),
        "status": status,
        "postgres": {
            "paid_orders": int(postgres_orders),
            "revenue": float(postgres_revenue),
        },
        "clickhouse": {
            "paid_orders": int(clickhouse_orders),
            "revenue": float(clickhouse_revenue),
            "table": REVENUE_TABLE,
            "final_modifier": True,
        },
        "delta_orders": delta_orders,
        "delta_revenue": float(delta_revenue),
        "revenue_tolerance": float(REVENUE_TOLERANCE),
    }

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    report_path = REPORTS_DIR / (
        f"reconciliation_{generated_at.strftime('%Y%m%dT%H%M%S%fZ')}.json"
    )
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    logging.info("Reconciliation report saved to %s (status=%s)", report_path, status)


with DAG(
    dag_id="daily_cdc_reconciliation",
    description="Compare valid paid orders in PostgreSQL and ClickHouse for the daily UTC interval.",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["cdc", "reconciliation"],
) as dag:
    PythonOperator(
        task_id="reconcile_postgres_clickhouse",
        python_callable=reconcile,
        retries=1,
    )