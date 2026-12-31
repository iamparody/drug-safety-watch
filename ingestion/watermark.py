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
    con.execute("""
        CREATE TABLE IF NOT EXISTS rejection_log (
            file_date DATE,
            rejection_reason VARCHAR,
            count INTEGER,
            logged_at TIMESTAMP DEFAULT current_timestamp,
            PRIMARY KEY (file_date, rejection_reason)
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


def log_rejections(file_date: date, reason_counts: dict[str, int]) -> None:
    """Upsert per-reason rejection counts for one bronze file into the rejection log."""
    if not reason_counts:
        return
    con = _connect()
    con.executemany(
        """
        INSERT INTO rejection_log (file_date, rejection_reason, count)
        VALUES (?, ?, ?)
        ON CONFLICT (file_date, rejection_reason) DO UPDATE SET
            count = excluded.count,
            logged_at = now()
        """,
        [(file_date, reason, count) for reason, count in reason_counts.items()],
    )
    con.close()


def get_rejection_summary() -> list[dict]:
    """Return all rejection log entries ordered by date desc."""
    con = _connect()
    rows = con.execute(
        "SELECT file_date, rejection_reason, count, logged_at FROM rejection_log ORDER BY file_date DESC"
    ).fetchall()
    con.close()
    return [
        {"file_date": r[0], "rejection_reason": r[1], "count": r[2], "logged_at": r[3]}
        for r in rows
    ]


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
