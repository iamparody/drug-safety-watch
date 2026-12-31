from datetime import date
from pathlib import Path

import duckdb

DB_PATH = Path(__file__).parent.parent / "data" / "warehouse.duckdb"


def _connect() -> duckdb.DuckDBPyConnection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DB_PATH))
    con.execute("""
        CREATE TABLE IF NOT EXISTS pipeline_watermarks (
            pipeline_name VARCHAR PRIMARY KEY,
            last_processed_date DATE,
            last_run_at TIMESTAMP DEFAULT current_timestamp,
            records_fetched INTEGER
        )
    """)
    return con


def get_watermark(pipeline_name: str) -> date | None:
    """Return the last successfully processed date for this pipeline, or None."""
    con = _connect()
    row = con.execute(
        "SELECT last_processed_date FROM pipeline_watermarks WHERE pipeline_name = ?",
        [pipeline_name]
    ).fetchone()
    con.close()
    return row[0] if row else None


def get_records_fetched(pipeline_name: str) -> int | None:
    """Return total records fetched in the last run, or None if no prior run exists."""
    con = _connect()
    row = con.execute(
        "SELECT records_fetched FROM pipeline_watermarks WHERE pipeline_name = ?",
        [pipeline_name],
    ).fetchone()
    con.close()
    return row[0] if row else None


def set_watermark(pipeline_name: str, last_processed_date: date, records_fetched: int) -> None:
    """Upsert the watermark after a successful pipeline run."""
    con = _connect()
    con.execute("""
        INSERT INTO pipeline_watermarks (pipeline_name, last_processed_date, records_fetched)
        VALUES (?, ?, ?)
        ON CONFLICT (pipeline_name) DO UPDATE SET
            last_processed_date = excluded.last_processed_date,
            last_run_at = now(),
            records_fetched = excluded.records_fetched
    """, [pipeline_name, last_processed_date, records_fetched])
    con.close()
