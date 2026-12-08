"""PostgreSQL helpers for the serving layer (aggregated data only)."""
from __future__ import annotations

from pathlib import Path

import pandas as pd
import psycopg2
import psycopg2.extras

from cityflow import config

SCHEMA = Path(__file__).resolve().parents[3] / "sql" / "schema.sql"


def connect():
    return psycopg2.connect(config.PG_DSN)


def init_schema() -> None:
    with connect() as conn, conn.cursor() as cur:
        cur.execute(SCHEMA.read_text())


def upsert(table: str, df: pd.DataFrame, keys: list[str]) -> int:
    if df.empty:
        return 0
    cols = list(df.columns)
    updates = ", ".join(f"{c}=EXCLUDED.{c}" for c in cols if c not in keys) or None
    sql = (f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s ON CONFLICT ({', '.join(keys)}) "
           + (f"DO UPDATE SET {updates}" if updates else "DO NOTHING"))
    rows = [tuple(None if pd.isna(v) else (v.item() if hasattr(v, "item") else v) for v in r)
            for r in df.itertuples(index=False, name=None)]
    with connect() as conn, conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, sql, rows, page_size=5000)
    return len(rows)


def replace(table: str, df: pd.DataFrame) -> int:
    """Swap a table's contents in ONE transaction. DELETE (not TRUNCATE) keeps the
    old rows visible to readers until the commit, so the dashboard never sees an
    empty table mid-reload."""
    cols = list(df.columns)
    rows = [tuple(None if pd.isna(v) else (v.item() if hasattr(v, "item") else v) for v in r)
            for r in df.itertuples(index=False, name=None)]
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"DELETE FROM {table}")
        psycopg2.extras.execute_values(
            cur, f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s", rows, page_size=5000)
    return len(rows)
