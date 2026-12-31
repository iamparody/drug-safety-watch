import io
import os
from datetime import date, datetime, timedelta

import boto3
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()

S3_BUCKET = os.getenv("S3_BUCKET", "")
AWS_REGION = os.getenv("AWS_REGION", "eu-north-1")

s3 = boto3.client("s3", region_name=AWS_REGION)

SEX_MAP = {"0": "unknown", "1": "male", "2": "female"}
AGE_UNIT_MAP = {
    "800": "decade",
    "801": "years",
    "802": "months",
    "803": "weeks",
    "804": "days",
    "805": "hours",
}
SERIOUS_MAP = {"1": True, "2": False}
REACTION_OUTCOME_MAP = {
    "1": "recovered",
    "2": "recovering",
    "3": "not_recovered",
    "4": "recovered_with_sequelae",
    "5": "fatal",
    "6": "unknown",
}
DRUG_CHARACTERIZATION_MAP = {
    "1": "suspect",
    "2": "concomitant",
    "3": "interacting",
}


def parse_fda_date(value: str | None) -> date | None:
    if not value:
        return None
    try:
        return datetime.strptime(str(value).strip(), "%Y%m%d").date()
    except ValueError:
        return None


def extract_generic_name(drug: dict) -> str | None:
    openfda = drug.get("openfda")
    if openfda is not None:
        generic = openfda.get("generic_name")
        if generic is not None and len(generic) > 0:
            return str(generic[0]).upper()
    fallback = drug.get("medicinalproduct")
    return str(fallback).upper() if fallback else None


def _rejection_reason(row: pd.Series) -> str | None:
    if pd.isna(row.get("safetyreportid")):
        return "missing_safetyreportid"
    if pd.isna(row.get("serious")):
        return "missing_serious"
    drugs = row.get("patient.drug")
    if not isinstance(drugs, (list, tuple, np.ndarray)) or len(drugs) == 0:
        return "no_drug"
    reactions = row.get("patient.reaction")
    if not isinstance(reactions, (list, tuple, np.ndarray)) or len(reactions) == 0:
        return "no_reaction"
    if parse_fda_date(row.get("receivedate")) is None:
        return "unparseable_receivedate"
    return None


def _build_events(valid: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "safetyreportid": valid["safetyreportid"],
        "receive_date": valid["receivedate"].apply(parse_fda_date),
        "is_serious": valid["serious"].map(SERIOUS_MAP).fillna(False),
        "is_serious_death": valid["seriousnessdeath"].map({"1": True}).fillna(False),
        "is_serious_hospitalization": valid["seriousnesshospitalization"].map({"1": True}).fillna(False),
        "is_serious_lifethreatening": valid["seriousnesslifethreatening"].map({"1": True}).fillna(False),
        "is_serious_disabling": valid["seriousnessdisabling"].map({"1": True}).fillna(False),
        "sex": valid["patient.patientsex"].map(SEX_MAP).fillna("unknown"),
        "age": pd.to_numeric(valid["patient.patientonsetage"], errors="coerce"),
        "age_unit": valid["patient.patientonsetageunit"].map(AGE_UNIT_MAP).fillna(None),
        "country": valid["occurcountry"],
        "report_type": valid["reporttype"],
    })


def _build_drugs(valid: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for _, row in valid.iterrows():
        for drug in row["patient.drug"]:
            rows.append({
                "safetyreportid": row["safetyreportid"],
                "generic_name": extract_generic_name(drug),
                "drug_characterization": DRUG_CHARACTERIZATION_MAP.get(
                    drug.get("drugcharacterization"), drug.get("drugcharacterization")
                ),
                "indication": drug.get("drugindication"),
                "route": drug.get("drugadministrationroute"),
            })
    return pd.DataFrame(rows)


def _build_reactions(valid: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for _, row in valid.iterrows():
        for rxn in row["patient.reaction"]:
            rows.append({
                "safetyreportid": row["safetyreportid"],
                "reaction_term": rxn.get("reactionmeddrapt"),
                "outcome": REACTION_OUTCOME_MAP.get(
                    rxn.get("reactionoutcome"), "unknown"
                ),
            })
    return pd.DataFrame(rows)


def _write_parquet(df: pd.DataFrame, key: str) -> None:
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), buf)
    buf.seek(0)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=buf.getvalue())
    print(f"    Wrote {len(df):,} rows → s3://{S3_BUCKET}/{key}", flush=True)


def _read_bronze(key: str) -> pd.DataFrame:
    buf = io.BytesIO()
    s3.download_fileobj(S3_BUCKET, key, buf)
    buf.seek(0)
    return pd.read_parquet(buf)


def transform_window(file_date: date) -> dict:
    """
    Read one bronze file, clean it, write events/drugs/reactions to silver.
    Returns row counts for lineage assertion.
    """
    date_str = file_date.strftime("%Y%m%d")
    bronze_key = f"raw/faers_{date_str}_{date_str}.parquet"
    print(f"\nTransforming {bronze_key}...", flush=True)

    df = _read_bronze(bronze_key)
    bronze_count = len(df)
    print(f"  Bronze rows: {bronze_count:,}", flush=True)

    # split into valid and rejected
    reasons = df.apply(_rejection_reason, axis=1)
    rejected = df[reasons.notna()].copy()
    valid = df[reasons.isna()].copy()

    if not rejected.empty:
        rejected["rejection_reason"] = reasons[reasons.notna()]
        _write_parquet(
            rejected,
            f"silver/rejected/faers_{date_str}.parquet",
        )
        from ingestion.watermark import log_rejections
        log_rejections(file_date, reasons[reasons.notna()].value_counts().to_dict())

    events_df = _build_events(valid)
    drugs_df = _build_drugs(valid)
    reactions_df = _build_reactions(valid)

    _write_parquet(events_df, f"silver/events/faers_{date_str}.parquet")
    _write_parquet(drugs_df, f"silver/drugs/faers_{date_str}.parquet")
    _write_parquet(reactions_df, f"silver/reactions/faers_{date_str}.parquet")

    # lineage: events output must match valid input row-for-row
    if len(events_df) != len(valid):
        raise RuntimeError(
            f"Lineage mismatch for {date_str}: "
            f"valid={len(valid)}, events_out={len(events_df)}"
        )
    # source = target: bronze rows must equal silver events + quarantined
    if len(events_df) + len(rejected) != bronze_count:
        raise RuntimeError(
            f"Lineage mismatch for {date_str}: "
            f"bronze={bronze_count}, events+rejected={len(events_df) + len(rejected)}"
        )

    print(
        f"  Done: {len(valid):,} valid, {len(rejected):,} rejected "
        f"(total {len(events_df) + len(rejected):,} = bronze {bronze_count:,} ✓)",
        flush=True,
    )

    return {
        "date": file_date,
        "bronze": bronze_count,
        "valid": len(valid),
        "rejected": len(rejected),
        "drugs": len(drugs_df),
        "reactions": len(reactions_df),
    }


def run_transform(start_date: date = date(2024, 1, 1), end_date: date = date(2024, 1, 8)) -> dict:
    total = rejected = skipped = 0
    current = start_date
    while current <= end_date:
        try:
            stats = transform_window(current)
            total += stats["bronze"]
            rejected += stats["rejected"]
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchKey":
                print(f"  Skipping {current}: bronze file not found (not yet ingested).", flush=True)
                skipped += 1
            else:
                raise
        current += timedelta(days=1)
    return {"total": total, "rejected": rejected, "skipped": skipped}


if __name__ == "__main__":
    run_transform()
