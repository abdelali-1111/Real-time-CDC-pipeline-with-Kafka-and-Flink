# Real-Time CDC Pipeline with Kafka and Flink

![Docker Compose](https://img.shields.io/badge/Docker%20Compose-v2-2496ED?logo=docker&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![Flink](https://img.shields.io/badge/Apache%20Flink-1.20.6-E6526F?logo=apacheflink&logoColor=white)
![Debezium](https://img.shields.io/badge/Debezium-2.7.3-FFCC00)
![License](https://img.shields.io/badge/License-not%20specified-lightgrey)

A local, end-to-end CDC and analytics project for an e-commerce workload. PostgreSQL changes are captured by Debezium, published as Avro events to Kafka, processed by Flink, and delivered to ClickHouse and an Iceberg lakehouse backed by MinIO. Airflow runs a daily PostgreSQL-to-ClickHouse reconciliation; Prometheus and Grafana expose operational metrics.

**Business use case:** track paid-order revenue by customer city in one-minute windows while retaining the source change history for analytics and audit.

**Delivery semantics and scope:** Flink checkpoints are configured at 30-second intervals. The keyed/upsert Kafka outputs and ClickHouse `ReplacingMergeTree` tables are designed to handle repeated updates idempotently (use `FINAL` when querying the ClickHouse serving table). This configuration does **not** establish a transactional, end-to-end exactly-once guarantee across PostgreSQL, Kafka, Flink, ClickHouse, and Iceberg. Event-time windows use a 10-second watermark delay. Orders with a non-positive amount are routed to Kafka and ClickHouse DLQs. Iceberg v2 tables provide an ACID lakehouse format and schema evolution support; the Flink SQL job still declares explicit source columns, so exposing a newly added source field downstream requires updating that job. Airflow's daily audit compares PostgreSQL with ClickHouse only; it does not currently reconcile Iceberg.

## Architecture and data flow

```text
                         ┌───────────────────────────────┐
                         │ Python order generator         │
                         │ PENDING → PAID / CANCELLED     │
                         └──────────────┬────────────────┘
                                        │ inserts / updates
                                        ▼
┌─────────────────────┐  WAL / pgoutput  ┌──────────────────────────────┐
│ PostgreSQL 16       │─────────────────▶│ Debezium Connect 2.7.3       │
│ ecommerce_db        │                  │ PostgreSQL connector         │
│ public.customers    │                  └──────────────┬───────────────┘
│ public.orders       │                                 │ Avro
└──────────┬──────────┘                      ┌───────────▼────────────┐
           │                                 │ Schema Registry        │
           │                                 │ Kafka in KRaft mode    │
           │                                 │ ecommerce.public.*    │
           │                                 └───────────┬────────────┘
           │                                             │
           │                                             ▼
           │                                ┌────────────────────────┐
           │                                │ Flink 1.20.6           │
           │                                │ Avro CDC, join,        │
           │                                │ 1-minute event windows │
           │                                └──────┬─────────┬───────┘
           │                         metrics / DLQ │         │ history + current
           │                                       ▼         ▼
           │                              ┌──────────────┐  ┌─────────────────────┐
           │                              │ ClickHouse   │  │ Iceberg REST Catalog│
           │                              │ serving + DLQ│  │ PostgreSQL catalog  │
           │                              └──────┬───────┘  └──────────┬──────────┘
           │                                     │                     │ S3
           │                                     │                     ▼
           │                                     │               ┌───────────┐
           │                                     │               │ MinIO     │
           │                                     │               │ warehouse │
           │                                     │               └───────────┘
           ▼                                     ▼
┌──────────────────────────────────────────────────────────────────────────┐
│ Airflow: daily PostgreSQL ↔ ClickHouse reconciliation → JSON audit report│
└──────────────────────────────────────────────────────────────────────────┘

Flink + ClickHouse metrics ──▶ Prometheus ──▶ Grafana dashboard
Kafka / Schema Registry / Connect ──▶ Kafka UI
```

### Technology stack and local access

The default passwords are read from `.env` and are intentionally not printed here. Keep the file local and replace demonstration credentials before exposing any service beyond your machine. Usernames below reflect the Compose configuration; the Debezium connector's database credentials are set in `debezium/register-connector.json`.

| Component | Role | Local access | Default login |
|---|---|---|---|
| PostgreSQL 16 | Transactional source (`ecommerce_db`) | `localhost:5432` | `cdc_user` / `POSTGRES_PASSWORD` |
| pgAdmin | PostgreSQL UI | <http://localhost:8085> | `admin@example.com` / `POSTGRES_PASSWORD` |
| Kafka KRaft | CDC event broker | `localhost:9092` (host); `kafka:29092` (Compose network) | No authentication |
| Schema Registry | Avro schemas | <http://localhost:8081> | No authentication |
| Debezium Connect | CDC connector REST API | <http://localhost:8083> | No authentication |
| Kafka UI | Browse topics, schemas, and connector | <http://localhost:8080> | No authentication |
| Flink JobManager | SQL jobs and Flink Web UI | <http://localhost:8082> | No authentication |
| ClickHouse | Serving analytics and DLQ | `localhost:8123` (HTTP) | `cdc_writer` / `CLICKHOUSE_PASSWORD` |
| MinIO S3 API | Object storage for Iceberg | <http://localhost:9000> | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| MinIO Console | Browse the `warehouse` bucket | <http://localhost:9001> | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Iceberg REST | Iceberg catalog API | <http://localhost:8181> | No authentication |
| Airflow | DAG UI and reconciliation | <http://localhost:8086> | `AIRFLOW_ADMIN_USERNAME` / `POSTGRES_PASSWORD` |
| Prometheus | Metrics and targets | <http://localhost:9090> | No authentication |
| Grafana | Dashboards | <http://localhost:3000> | `GRAFANA_ADMIN_USER` / `POSTGRES_PASSWORD` |

Kafka, Schema Registry, Debezium, the UIs, and the monitoring interfaces are configured without authentication. Their local bindings are for development, not for untrusted networks.

## Repository layout

| Path | Contents |
|---|---|
| `postgres/` | PostgreSQL initialization SQL: source tables, replica identity, publication, and seed customers. |
| `generator/` | Python simulator and its container dependencies. |
| `debezium/` | Debezium Connect image with the Confluent Avro converter and connector registration JSON. |
| `flink/` | Flink image, streaming SQL job, and PowerShell job-submission script. |
| `clickhouse/` | ClickHouse schema, Kafka engine table, and materialized view. |
| `airflow/` | Airflow image, daily reconciliation DAG, and mounted JSON report directory. |
| `monitoring/` | Prometheus scrape configuration, ClickHouse metrics endpoint, and Grafana provisioning/dashboard. |
| `docker-compose.yml` | Local services, dependencies, health checks, ports, resource limits, and named volumes. |
| `.env` | Local credentials and Compose settings. Do not commit real secrets. |

## Prerequisites and resource requirements

- Docker Desktop with Docker Compose v2 (`docker compose`), or Docker Engine + Compose v2 on Linux.
- PowerShell 7 or Windows PowerShell for the supplied `flink/submit-job.ps1`; Bash is suitable for the Compose and `curl` commands below. PowerShell 7 (`pwsh`) can also run the script on Linux/macOS.
- **Recommended host:** 16 GB RAM. Allocate enough memory to Docker Desktop to accommodate the configured service limits and leave memory for the OS and Docker. Flink, Kafka, Debezium, ClickHouse, and Airflow are the largest services; Kafka and JVM heap/process limits are set in Compose.
- A few GB of free disk space for container images and persistent volumes. The Kafka, PostgreSQL, ClickHouse, MinIO, Airflow, Prometheus, and Grafana volumes persist across restarts.

## Step-by-step runbook

Run commands from the repository root.

### Step 0 — Clone and configure `.env`

```bash
git clone https://github.com/abdelali-1111/Real-time-CDC-pipeline-with-Kafka-and-Flink.git
cd Real-time-CDC-pipeline-with-Kafka-and-Flink
```

```powershell
git clone https://github.com/abdelali-1111/Real-time-CDC-pipeline-with-Kafka-and-Flink.git
Set-Location .\Real-time-CDC-pipeline-with-Kafka-and-Flink
```

Create or update the untracked/local `.env` file. Use private values; do not paste real passwords into a public issue or commit them. These are the variable names expected by Compose and the Flink submission script:

```dotenv
POSTGRES_USER=cdc_user
POSTGRES_PASSWORD=replace-with-a-local-password
POSTGRES_DB=ecommerce_db
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
PGADMIN_DEFAULT_EMAIL=admin@example.com
PGADMIN_DEFAULT_PASSWORD=replace-with-a-local-password
CLICKHOUSE_DB=ecommerce_analytics
CLICKHOUSE_USER=cdc_writer
CLICKHOUSE_PASSWORD=replace-with-a-local-password
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=replace-with-a-local-password
MINIO_BUCKET=warehouse
AIRFLOW_ADMIN_USERNAME=admin
GRAFANA_ADMIN_USER=admin
```

`PGADMIN_DEFAULT_PASSWORD` is present in the environment file, but Compose configures the pgAdmin password from `POSTGRES_PASSWORD`. The connector JSON contains its own PostgreSQL user/password fields; keep those credentials aligned with the PostgreSQL settings before starting the connector. Do not commit a populated `.env`.

Check Compose interpolation without printing secret values:

```powershell
docker compose config --quiet
```

```bash
docker compose config --quiet
```

### Step 1 — Start the source, Kafka, CDC, and analytical storage

Start PostgreSQL and the single-node Kafka KRaft broker:

```powershell
docker compose up -d postgres kafka
docker compose ps
```

```bash
docker compose up -d postgres kafka
docker compose ps
```

Wait until both report healthy. Then start Schema Registry, Debezium, the one-shot automatic connector registration service, and Kafka UI:

```powershell
docker compose up -d schema-registry debezium debezium-register kafka-ui
docker compose ps
```

```bash
docker compose up -d schema-registry debezium debezium-register kafka-ui
docker compose ps
```

The Iceberg REST catalog is configured to connect to a separate PostgreSQL database named `iceberg_catalog`; the PostgreSQL initialization script creates `ecommerce_db` but does not create this catalog database. Create it once before starting Iceberg REST:

```powershell
docker compose exec postgres createdb -U cdc_user iceberg_catalog
```

```bash
docker compose exec postgres createdb -U cdc_user iceberg_catalog
```

If the catalog database already exists, skip this command. Start the continuously running order/customer generator after PostgreSQL is healthy:

```powershell
docker compose up -d generator
```

```bash
docker compose up -d generator
```

Debezium's health check allows a 180-second startup period. Next start ClickHouse and the MinIO/Iceberg services. Compose starts the MinIO initialization and bucket-creation dependencies:

```powershell
docker compose up -d clickhouse minio iceberg-rest
docker compose ps
```

```bash
docker compose up -d clickhouse minio iceberg-rest
docker compose ps
```

`debezium-register` posts `debezium/register-connector.json` to Connect after the Connect health check succeeds. Check service health and the connector:

```powershell
Invoke-RestMethod http://localhost:8083/connectors
Invoke-RestMethod http://localhost:8083/connectors/ecommerce-postgres-connector/status
```

```bash
curl -fsS http://localhost:8083/connectors
curl -fsS http://localhost:8083/connectors/ecommerce-postgres-connector/status
```

The connector takes an initial snapshot and then streams WAL changes. Open [Kafka UI](http://localhost:8080) and check for `ecommerce.public.customers` and `ecommerce.public.orders`. Because registration runs automatically, do not POST the same connector again unless it has first been removed; a duplicate registration returns a conflict.

### Step 2 — Build Flink and submit the SQL job

Build the configured Flink image and start the JobManager and TaskManager:

```powershell
docker compose up -d --build flink-jobmanager flink-taskmanager
```

```bash
docker compose up -d --build flink-jobmanager flink-taskmanager
```

Submit the SQL job from PowerShell. The script reads required values from `.env`, renders a temporary SQL file, copies it to the JobManager, invokes the SQL Client with the Kafka, Avro/Schema Registry, and ClickHouse connector JARs, and removes the temporary file:

```powershell
.\flink\submit-job.ps1
```

```bash
pwsh -File ./flink/submit-job.ps1
```

The repository does not include a separate Bash submission script. Check [Flink Web UI](http://localhost:8082) for the running statement-set job. The SQL writes one-minute paid-order metrics to `orders-metrics-1m`, `orders-metrics-clickhouse-cdc`, and `lakehouse.ecommerce.revenue_metrics_current`; invalid amounts are routed to `orders-dlq` and `ecommerce_analytics.orders_dlq`. Raw order CDC events are archived in `lakehouse.ecommerce.orders_history`.

### Step 3 — Start Airflow and monitoring

```powershell
docker compose up -d airflow prometheus grafana
docker compose ps
```

```bash
docker compose up -d airflow prometheus grafana
docker compose ps
```

Open [Airflow](http://localhost:8086), [Prometheus](http://localhost:9090), and [Grafana](http://localhost:3000). Grafana provisions its Prometheus data source and the dashboard from `monitoring/grafana/`. Prometheus scrapes Flink JobManager/TaskManager and ClickHouse on the Compose network; these metric ports are not published to the host.

## End-to-end verification

### Check the ClickHouse serving table and DLQ

Query the latest materialized revenue windows. `FINAL` applies the latest version for each replacing key:

```powershell
docker compose exec clickhouse sh -lc 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT * FROM ecommerce_analytics.revenue_by_city_1m FINAL WHERE order_count > 0 ORDER BY window_start DESC LIMIT 20"'
```

```bash
docker compose exec clickhouse sh -lc 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT * FROM ecommerce_analytics.revenue_by_city_1m FINAL WHERE order_count > 0 ORDER BY window_start DESC LIMIT 20"'
```

Check invalid orders routed to the ClickHouse DLQ:

```powershell
docker compose exec clickhouse sh -lc 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT order_id, total_amount, error_reason FROM ecommerce_analytics.orders_dlq ORDER BY version DESC LIMIT 20"'
```

```bash
docker compose exec clickhouse sh -lc 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT order_id, total_amount, error_reason FROM ecommerce_analytics.orders_dlq ORDER BY version DESC LIMIT 20"'
```

### Inspect Iceberg data in MinIO

Open the [MinIO Console](http://localhost:9001), sign in with `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` from `.env`, and browse the `warehouse` bucket. After Flink has processed events, look under the Iceberg warehouse paths for the `ecommerce` namespace and the `orders_history` and `revenue_metrics_current` tables. Iceberg metadata and data files (including Parquet files) are stored in that bucket; the REST catalog metadata is backed by PostgreSQL's `iceberg_catalog` database.

### Run the daily reconciliation manually

In [Airflow](http://localhost:8086), locate `daily_cdc_reconciliation` and select **Trigger DAG**. The DAG compares paid, positive-amount orders in the selected UTC data interval between `ecommerce_db.public.orders` and `ecommerce_analytics.revenue_by_city_1m`. It emits `PASS` when order counts match and revenue differs by no more than `0.01`; otherwise it emits `WARN`. The report is written to `airflow/reports/reconciliation_<UTC timestamp>.json` on the host. This DAG currently checks ClickHouse, not Iceberg.

### Exercise the invalid-amount DLQ

The PostgreSQL schema permits a non-positive `total_amount`, which makes it possible to test the Flink DLQ without altering the table constraints:

```powershell
docker compose exec postgres psql -U cdc_user -d ecommerce_db -c "INSERT INTO public.orders (customer_id, product_name, quantity, total_amount, status) VALUES (1, 'DLQ test', 1, -1.00, 'PAID');"
```

```bash
docker compose exec postgres psql -U cdc_user -d ecommerce_db -c "INSERT INTO public.orders (customer_id, product_name, quantity, total_amount, status) VALUES (1, 'DLQ test', 1, -1.00, 'PAID');"
```

Wait for the CDC event and check `orders-dlq` in Kafka UI or query `ecommerce_analytics.orders_dlq` as above. Flink filters these values out of the paid-revenue aggregation and records the reason `total_amount must be greater than zero`. The test uses the seeded customer with `customer_id = 1`.

### Exercise source schema evolution

Add a nullable field to PostgreSQL and inspect the new Debezium schema in Schema Registry/Kafka UI:

```powershell
docker compose exec postgres psql -U cdc_user -d ecommerce_db -c "ALTER TABLE public.orders ADD COLUMN source_note TEXT;"
```

```bash
docker compose exec postgres psql -U cdc_user -d ecommerce_db -c "ALTER TABLE public.orders ADD COLUMN source_note TEXT;"
```

The new source field is not automatically projected by the current Flink `orders` schema or written into the existing Iceberg history table. To carry it through the pipeline, update the corresponding Flink source/history table definitions and sink projection in `flink/job.sql`, then redeploy the job using a compatible schema change strategy. To undo the source-only test field:

```sql
ALTER TABLE public.orders DROP COLUMN source_note;
```

## Troubleshooting

| Symptom | Checks and recovery |
|---|---|
| Debezium takes a long time to start or is unhealthy | Allow the configured 180-second startup period. Check dependencies with `docker compose ps` and logs with `docker compose logs --tail 100 debezium schema-registry kafka postgres`. Confirm the connector user/password in `debezium/register-connector.json` match the source database credentials; then check `/connectors/ecommerce-postgres-connector/status`. |
| Connector is healthy but topics are missing | Verify the connector status and table list (`public.customers,public.orders`), then allow the initial snapshot to finish. Inspect Debezium and Kafka logs with `docker compose logs --tail 100 debezium kafka`. |
| Flink reports `ClassNotFoundException` or missing connector JARs | Rebuild the Flink image after Dockerfile or dependency changes: `docker compose build --no-cache flink-jobmanager`, then recreate both Flink services with `docker compose up -d --force-recreate flink-jobmanager flink-taskmanager`. The submission script supplies the Kafka, Avro/Confluent, and ClickHouse JARs; Iceberg runtime JARs are installed in the image. |
| Docker runs out of memory or services restart | Increase Docker Desktop's memory allocation or stop optional interfaces (`docker compose stop pgadmin kafka-ui`). Run fewer services while debugging and inspect `docker compose logs --tail 100 <service>`. Avoid increasing Flink parallelism without increasing its allocated memory. |
| ClickHouse has no rows or displays duplicate versions | Check that the Flink job is RUNNING, both metric topics exist, and the ClickHouse Kafka materialized view is consuming. Query the serving table with `FINAL`; initialize scripts are only applied automatically on first volume creation. |
| Job submission fails on Linux/macOS | Install PowerShell 7 and run `pwsh -File ./flink/submit-job.ps1` from the repository root. The script requires the listed ClickHouse and MinIO variables in `.env`. |

## Stop and clean up

Stop and remove the Compose containers and network while preserving named-volume data:

```powershell
docker compose down
```

```bash
docker compose down
```

To delete **all persisted local pipeline data** (PostgreSQL, Kafka, ClickHouse, MinIO/Iceberg, Airflow, Prometheus, and Grafana) as well:

```powershell
docker compose down -v
```

```bash
docker compose down -v
```

`down -v` is destructive and cannot be undone. Do not use it if you need to retain database contents, Kafka offsets, lakehouse files, reports/metadata volumes, or dashboards/settings.
