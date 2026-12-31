import io
import os
import time
from datetime import date, timedelta

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from dotenv import load_dotenv

from ingestion.watermark import get_watermark, set_watermark

load_dotenv()

BASE_URL = "https://api.fda.gov/drug/event.json"
API_KEY = os.getenv("FDA_API_KEY", "")
S3_BUCKET = os.getenv("S3_BUCKET", "")
AWS_REGION = os.getenv("AWS_REGION", "eu-north-1")

PIPELINE_NAME = "faers"
LOOKBACK_DAYS = 14      # catch late-arriving reports
WINDOW_DAYS = 1         # 1 day per window (~3,400 records, skip never exceeds 3,000)
FDA_PAGE_LIMIT = 26000  # OpenFDA hard pagination cap

s3 = boto3.client("s3", region_name=AWS_REGION)


def _s3_key(start: date, end: date) -> str:
    return f"bronze/faers_{start.strftime('%Y%m%d')}_{end.strftime('%Y%m%d')}.parquet"


def _save_to_s3(df: pd.DataFrame, start: date, end: date) -> str:
    """Write DataFrame as Parquet directly to S3. Returns the S3 key."""
    key = _s3_key(start, end)
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(df), buffer)
    buffer.seek(0)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=buffer.getvalue())
    return key


def _search_param(start: date, end: date) -> str:
    return f"receivedate:[{start.strftime('%Y%m%d')} TO {end.strftime('%Y%m%d')}]"


def fetch_window(start: date, end: date, limit: int = 1000, max_records: int | None = None) -> pd.DataFrame:
    """Fetch all adverse event reports between start and end date."""
    records = []
    total = None
    skip = 0

    print(f"  Fetching {start} → {end}...")

    while True:
        params = {
            "api_key": API_KEY,
            "search": _search_param(start, end),
            "limit": limit,
            "skip": skip,
        }

        for attempt in range(3):
            print(f"    [page skip={skip}] attempt {attempt + 1}/3 — fetching...", flush=True)
            try:
                response = requests.get(BASE_URL, params=params, timeout=60)
                if response.status_code == 404:
                    break
                response.raise_for_status()
                body = response.json()
                print(f"    [page skip={skip}] OK", flush=True)
                break
            except Exception as e:  # noqa: BLE001
                print(f"    [page skip={skip}] FAILED: {e}", flush=True)
                time.sleep(5 * (attempt + 1))
        else:
            raise RuntimeError(f"All 3 attempts failed for skip={skip}")

        if total is None:
            total = body["meta"]["results"]["total"]

        records.extend(body["results"])
        print(f"    Page {skip // limit + 1}: {len(records):,} / {total:,}")

        if len(records) >= total:
            break
        if max_records and len(records) >= max_records:
            break

        skip += limit

        if skip >= FDA_PAGE_LIMIT:
            print(f"    OpenFDA page limit reached at {len(records):,} records.")
            break

        time.sleep(0.1)

    print(f"    Got {len(records):,} records.")
    return pd.json_normalize(records)


def run_incremental(
    start_date: date | None = None,
    end_date: date = date(2024, 1, 31),
) -> None:
    """Fetch FAERS incrementally using 6-day windows, save each to S3, update watermark per window."""
    watermark = get_watermark(PIPELINE_NAME)

    if start_date is None:
        if watermark:
            start_date = watermark - timedelta(days=LOOKBACK_DAYS)
            print(f"Resuming from watermark: {watermark} (lookback to {start_date})")
        else:
            start_date = date(2024, 1, 1)
            print(f"No watermark found. Starting fresh from {start_date}.")

    total_fetched = 0
    current = start_date

    while current <= end_date:
        window_end = min(current + timedelta(days=WINDOW_DAYS - 1), end_date)
        df = fetch_window(current, window_end)

        if not df.empty:
            key = _save_to_s3(df, current, window_end)
            total_fetched += len(df)
            print(f"    Saved → s3://{S3_BUCKET}/{key}")
            # watermark updated per window so a failure mid-run resumes from last success
            set_watermark(PIPELINE_NAME, window_end, total_fetched)

        current = window_end + timedelta(days=1)

    print(f"\nDone. {total_fetched:,} records saved. Watermark: {end_date}.")


if __name__ == "__main__":
    run_incremental()
