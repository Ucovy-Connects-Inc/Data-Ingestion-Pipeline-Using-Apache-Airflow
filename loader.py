from __future__ import annotations

import sqlite3
from pathlib import Path
import pandas as pd

def init_sqlite(db_path: str) -> None:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS customers (
                customer_id   INTEGER PRIMARY KEY,
                first_name    TEXT NOT NULL,
                last_name     TEXT NOT NULL,
                email         TEXT NOT NULL,
                phone         TEXT,
                city          TEXT,
                state         TEXT,
                created_at    TEXT NOT NULL
            );
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS products (
                product_id  INTEGER PRIMARY KEY,
                sku         TEXT NOT NULL,
                name        TEXT NOT NULL,
                category    TEXT NOT NULL,
                price       REAL NOT NULL,
                is_active   INTEGER NOT NULL,
                created_at  TEXT NOT NULL
            );
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                order_id      INTEGER PRIMARY KEY,
                customer_id   INTEGER NOT NULL,
                product_id    INTEGER NOT NULL,
                quantity      INTEGER NOT NULL,
                unit_price    REAL NOT NULL,
                total_amount  REAL NOT NULL,
                status        TEXT NOT NULL,
                ordered_at    TEXT NOT NULL,
                FOREIGN KEY(customer_id) REFERENCES customers(customer_id),
                FOREIGN KEY(product_id) REFERENCES products(product_id)
            );
        """)
        conn.commit()

def upsert_sqlite(df: pd.DataFrame, table: str, db_path: str, pk: str) -> int:
    """Upsert rows into SQLite using INSERT OR REPLACE."""
    if df.empty:
        return 0

    cols = list(df.columns)
    placeholders = ",".join(["?"] * len(cols))
    col_list = ",".join(cols)

    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys=ON;")
        sql = f"INSERT OR REPLACE INTO {table} ({col_list}) VALUES ({placeholders})"
        conn.executemany(sql, df[cols].itertuples(index=False, name=None))
        conn.commit()

    return len(df)
