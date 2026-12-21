import os
import time
import requests
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

BASE_URL = "https://api.fda.gov/drug/event.json"
API_KEY = os.getenv("FDA_API_KEY", "")
RAW_DIR = Path(__file__).parent.parent / "data" / "raw"

QUARTER_DATES = {
    "Q1": ("0101", "0331"),
    "Q2": ("0401", "0630"),
    "Q3": ("0701", "0930"),
    "Q4": ("1001", "1231"),
}


def _date_range(year: int, quarter: str) -> str:
    start, end = QUARTER_DATES[quarter]
    return f"receivedate:[{year}{start} TO {year}{end}]"


def fetch_quarter(year: int, quarter: str, limit: int = 1000, max_records: int = None) -> pd.DataFrame:
    """Fetch adverse event reports for a given quarter. max_records caps total rows (for testing)."""
    records = []
    total = None
    skip = 0

    print(f"Fetching FAERS {year}{quarter}...")

    while True:
        params = {
            "api_key": API_KEY,
            "search": _date_range(year, quarter),
            "limit": limit,
            "skip": skip,
        }
        response = requests.get(BASE_URL, params=params, timeout=30)
        response.raise_for_status()
        body = response.json()

        if "error" in body:
            if body["error"].get("code") == "NOT_FOUND":
                break
            raise RuntimeError(body["error"])

        if total is None:
            total = body["meta"]["results"]["total"]
            print(f"  Total records: {total:,}")

        records.extend(body["results"])
        print(f"  Fetched {len(records):,} / {total:,}")

        if len(records) >= total:
            break
        if max_records and len(records) >= max_records:
            break

        skip += limit
        time.sleep(0.5)

    return pd.json_normalize(records)


def save_quarter(year: int, quarter: str) -> Path:
    """Fetch a quarter and save to data/raw/faers_YYYYqQ.parquet. Idempotent."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    out = RAW_DIR / f"faers_{year}{quarter}.parquet"

    df = fetch_quarter(year, quarter)

    if df.empty:
        print(f"No data returned for {year} {quarter}.")
        return out

    pq.write_table(pa.Table.from_pandas(df), out)
    print(f"Saved {len(df):,} records → {out}")
    return out


if __name__ == "__main__":
    save_quarter(2024, "Q1")
