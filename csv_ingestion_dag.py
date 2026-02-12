from __future__ import annotations

import os
import logging
import pandas as pd
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.operators.email import EmailOperator
from datetime import datetime, timedelta

from include.etl.utils import resolve_input_file, move_to_archive, ensure_dir
from include.etl.validators import validate_schema, validate_not_null, coerce_types, ValidationError
from include.etl.loader import init_sqlite, upsert_sqlite

LOGGER = logging.getLogger(__name__)

RAW_DIR = os.environ.get("RAW_DIR", "/opt/airflow/data/raw")
ARCHIVE_DIR = os.environ.get("ARCHIVE_DIR", "/opt/airflow/data/archive")
DB_PATH = os.environ.get("SQLITE_DB_PATH", "/opt/airflow/db/warehouse.sqlite")

DATASETS = [
    {
        "name": "customers",
        "table": "customers",
        "pk": "customer_id",
        "expected_columns": ["customer_id","first_name","last_name","email","phone","city","state","created_at"],
        "required_columns": ["customer_id","first_name","last_name","email","created_at"],
        "dtype_map": {
            "customer_id": "int64",
            "first_name": "string",
            "last_name": "string",
            "email": "string",
            "created_at": "string",
        },
    },
    {
        "name": "products",
        "table": "products",
        "pk": "product_id",
        "expected_columns": ["product_id","sku","name","category","price","is_active","created_at"],
        "required_columns": ["product_id","sku","name","category","price","is_active","created_at"],
        "dtype_map": {
            "product_id": "int64",
            "price": "float64",
            "is_active": "int64",
            "sku": "string",
            "name": "string",
            "category": "string",
            "created_at": "string",
        },
    },
    {
        "name": "orders",
        "table": "orders",
        "pk": "order_id",
        "expected_columns": ["order_id","customer_id","product_id","quantity","unit_price","total_amount","status","ordered_at"],
        "required_columns": ["order_id","customer_id","product_id","quantity","unit_price","total_amount","status","ordered_at"],
        "dtype_map": {
            "order_id": "int64",
            "customer_id": "int64",
            "product_id": "int64",
            "quantity": "int64",
            "unit_price": "float64",
            "total_amount": "float64",
            "status": "string",
            "ordered_at": "string",
        },
    },
]

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

def _subject(ds_name: str) -> str:
    return f"[Airflow] CSV ingestion failed for {ds_name}"

@dag(
    dag_id="local_csv_to_sqlite_daily_ingestion",
    description="Daily local CSV ingestion into SQLite with validation, retries, dynamic tasks, and archiving.",
    schedule="0 2 * * *",
    start_date=datetime(2026, 2, 10),
    catchup=True,
    default_args=default_args,
    tags=["local", "csv", "sqlite", "taskflow"],
    max_active_runs=1,
)
def csv_ingestion_dag():

    @task()
    def init_db():
        ensure_dir(os.path.dirname(DB_PATH))
        LOGGER.info("Initializing SQLite DB at %s", DB_PATH)
        init_sqlite(DB_PATH)
        return DB_PATH

    @task()
    def extract(dataset: dict, ds_nodash: str) -> dict:
        file_path = resolve_input_file(RAW_DIR, dataset["name"], ds_nodash)
        LOGGER.info("Extracting dataset=%s file=%s", dataset["name"], file_path)

        if not os.path.exists(file_path):
            raise AirflowFailException(f"Expected input file not found: {file_path}")

        df = pd.read_csv(file_path)
        LOGGER.info("Read %s rows for %s", len(df), dataset["name"])
        return {"dataset": dataset, "file_path": file_path, "row_count": int(len(df))}

    @task()
    def transform(payload: dict) -> dict:
        dataset = payload["dataset"]
        file_path = payload["file_path"]

        LOGGER.info("Validating dataset=%s", dataset["name"])
        df = pd.read_csv(file_path)

        try:
            validate_schema(df, dataset["expected_columns"])
            validate_not_null(df, dataset["required_columns"])
            df = coerce_types(df, dataset["dtype_map"])
        except ValidationError as e:
            LOGGER.exception("Validation failed for %s", dataset["name"])
            raise AirflowFailException(str(e))

        # Light cleanups
        if dataset["name"] == "customers":
            df["email"] = df["email"].str.lower().str.strip()
        if dataset["name"] == "products":
            df["sku"] = df["sku"].str.upper().str.strip()
        if dataset["name"] == "orders":
            df["status"] = df["status"].str.upper().str.strip()

        cleaned_path = file_path.replace(".csv", "_cleaned.csv")
        df.to_csv(cleaned_path, index=False)
        LOGGER.info("Wrote cleaned file=%s rows=%s", cleaned_path, len(df))

        payload["cleaned_path"] = cleaned_path
        payload["cleaned_row_count"] = int(len(df))
        return payload

    @task()
    def load_to_sqlite(payload: dict, db_path: str) -> dict:
        dataset = payload["dataset"]
        cleaned_path = payload["cleaned_path"]

        LOGGER.info("Loading dataset=%s cleaned_file=%s into table=%s", dataset["name"], cleaned_path, dataset["table"])
        df = pd.read_csv(cleaned_path)

        inserted = upsert_sqlite(df, dataset["table"], db_path, pk=dataset["pk"])
        LOGGER.info("Loaded %s rows into %s", inserted, dataset["table"])

        payload["loaded_rows"] = int(inserted)
        return payload

    @task()
    def archive(payload: dict) -> dict:
        dataset = payload["dataset"]
        file_path = payload["file_path"]
        cleaned_path = payload["cleaned_path"]

        LOGGER.info("Archiving dataset=%s", dataset["name"])
        archived_raw = move_to_archive(file_path, ARCHIVE_DIR)
        archived_clean = move_to_archive(cleaned_path, ARCHIVE_DIR)

        payload["archived_raw"] = archived_raw
        payload["archived_cleaned"] = archived_clean
        return payload

    def failure_email_task(ds_name: str):
        return EmailOperator(
            task_id=f"email_on_failure__{ds_name}",
            to=os.environ.get("ALERT_EMAIL_TO", "alerts@example.com"),
            subject=_subject(ds_name),
            html_content=f"""<p>Dataset <b>{ds_name}</b> failed for execution date: {{{{ ds }}}}</p>
                           <p>Check Airflow task logs for details.</p>""",
            trigger_rule="one_failed",
        )

    db_path = init_db()

    extracted = extract.expand(dataset=DATASETS, ds_nodash=["{{ ds_nodash }}"] * len(DATASETS))
    transformed = transform.expand(payload=extracted)
    loaded = load_to_sqlite.partial(db_path=db_path).expand(payload=transformed)
    archived = archive.expand(payload=loaded)

    email_tasks = [failure_email_task(d["name"]) for d in DATASETS]
    for et in email_tasks:
        archived >> et

    return archived

csv_ingestion_dag()
