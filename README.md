# Drug Safety Watch

A pharmacovigilance data pipeline that transforms 21M+ raw FDA adverse event reports into a reliable, analyst-ready data product for drug safety officers.

## Business Problem

Pharmaceutical safety officers need to know which drugs are generating serious adverse events, in which patient profiles, and whether trends are improving or worsening quarter over quarter. The FDA publishes this data publicly via FAERS — but in a form no analyst can query directly: nested, coded, dirty, and unmodeled.

This pipeline makes it usable.

## North Star Question

> For any given drug, how many serious adverse events were reported this quarter vs last, and what reactions are driving the severity?

## What It Does

| Stage | Tool | Job |
|-------|------|-----|
| Ingest | Python + OpenFDA API | Pull daily FAERS windows, store as Parquet on S3 |
| Transform | Python + RxNorm API | Clean, flatten, normalize drug names |
| Model | dbt + DuckDB | Staging → marts analysts can trust |
| Orchestrate | Apache Airflow | Incremental runs, retries, SLA alerts |
| Quality | dbt tests + custom checks | Every record in the mart earned its place |

## Architecture

```
OpenFDA API
    ↓
Python ingestion client (daily windows, watermark-based)
    ↓
S3 bronze/ — raw Parquet, one file per day, never modified
    ↓
S3 silver/ — cleaned, flattened, deduplicated Parquet
    ↓
dbt + DuckDB — gold marts, analyst-facing
    ↓
Safety Officer
```

| Layer | Location | Description |
|-------|----------|-------------|
| Bronze | `s3://drug-safety-watch-raw/bronze/` | Raw from API, never touched |
| Silver | `s3://drug-safety-watch-raw/silver/` | Cleaned, decoded, flattened |
| Gold | DuckDB marts | Business metrics, analyst-ready |

## Data Source

[OpenFDA Drug Adverse Events API](https://open.fda.gov/apis/drug/event/) — 21M+ reports, updated quarterly, free and public.

## Project Structure

```
drug-safety-watch/
├── ingestion/        # API fetch layer — raw data only
├── transform/        # Cleaning, decoding, normalization
├── models/           # dbt: staging → intermediate → marts
├── dags/             # Airflow orchestration
├── tests/            # Unit and integration tests
└── docs/             # Data dictionary for analysts
```

## Key Design Decisions

- **Idempotent by default** — every stage can be re-run safely; no duplicates
- **Incremental by quarter** — only new FAERS quarters are processed
- **Drug name normalization via RxNorm** — brand names mapped to generics so "Advil" and "ibuprofen" are the same drug
- **Rejected records tracked** — anything that fails quality checks lands in a rejection table with a reason, never silently dropped
- **Analyst-facing marts** — no coded fields, no raw FDA field names, no `SELECT *`

## Setup

```bash
cp .env.example .env        # fill in your config
pip install -e ".[dev]"     # install dependencies
```

## Governance

See [CLAUDE.md](CLAUDE.md) for architecture rules, coding standards, and definition of done.
