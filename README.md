# Data-Ingestion-Pipeline-Using-Apache-Airflow
Design and deploy an Airflow DAG that automates the daily ingestion of local CSV data into a relational database (e.g., SQLite or PostgreSQL). The workflow should include data validation, logging, and retry logic, just like a real production pipeline - but using local components instead of S3 and Snowflake.
# Local CSV → SQLite daily ingestion (Airflow TaskFlow)

This repo implements a production-style local ETL pipeline:
- Reads daily CSV drops from `data/raw/`
- Validates schema + not-null constraints
- Cleans fields and loads into a local **SQLite** warehouse (`db/warehouse.sqlite`)
- Archives raw + cleaned files into `data/archive/`
- Retries on transient failures and sends email alerts (via **MailHog** locally)

## Included sample data

- `customers.csv`
- `products.csv`
- `orders.csv`

## Quick start (Docker Compose)
```bash
cd airflow_local_csv_ingestion
docker compose up airflow-init
docker compose up
```

- Airflow UI: http://localhost:8080 (admin/admin)
- MailHog UI (captures "emails"): http://localhost:8025

## Run the DAG
In Airflow UI:
1. Open DAG: `local_csv_to_sqlite_daily_ingestion`
2. Trigger/backfill the date `2026-02-12`.
3. After success, check:
   - SQLite DB: `db/warehouse.sqlite`
   - Archived files: `data/archive/`

## File naming convention
Daily drops must follow:
- `<dataset>_<ds_nodash>.csv`
Example: `customers_20260212.csv`
