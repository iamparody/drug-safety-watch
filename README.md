# Drug Safety Watch

> A production-grade pharmacovigilance data pipeline that transforms 21M+ raw FDA adverse event reports into a reliable, analyst-ready data product for drug safety officers.

![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.3-017CEE?logo=apacheairflow&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.12-FF694B?logo=dbt&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-2.0-FFF000?logo=duckdb&logoColor=black)
![AWS S3](https://img.shields.io/badge/AWS%20S3-Lakehouse-FF9900?logo=amazons3&logoColor=white)
![pytest](https://img.shields.io/badge/pytest-tested-0A9EDC?logo=pytest&logoColor=white)

---

## The Business Problem

Pharmaceutical safety officers need to know which drugs are generating serious adverse events, in which patient profiles, and whether trends are improving or worsening over time.

The FDA publishes this data publicly via FAERS — but in a form no analyst can query directly: nested JSON, coded fields, dirty drug names, and no consistent schema. This pipeline makes it usable.

**North star question:**
> For any given drug, how many serious adverse events were reported this quarter vs last, and what reactions are driving the severity?

---

## Architecture

This pipeline follows the **Medallion Lakehouse** pattern — a production standard for scalable data platforms.

```
OpenFDA REST API  (21M+ adverse event reports)
        |
        v
  [ Ingestion Layer ]
  Python client — daily windows, watermark-based incremental loads
        |
        v
  S3  bronze/     Raw Parquet, one file per day, immutable
        |
        v
  [ Transform Layer ]
  Python — flatten, decode, deduplicate, validate
        |
        v
  S3  silver/     Cleaned, structured Parquet
        |
        v
  [ Modeling Layer ]
  dbt + DuckDB — staging, intermediate, gold marts
        |
        v
  Safety Officer Dashboard
```

| Layer | Location | Purpose |
|-------|----------|---------|
| Bronze | `s3://drug-safety-watch-raw/bronze/` | Raw from API, never modified |
| Silver | `s3://drug-safety-watch-raw/silver/` | Cleaned, decoded, flattened |
| Gold | DuckDB marts | Business metrics, analyst-ready |

---

## Pipeline Stages

| Stage | Stack | Responsibility |
|-------|-------|---------------|
| Ingestion | Python, OpenFDA API, boto3 | Pull daily FAERS windows, land to S3 bronze |
| Transform | Python, pandas, pyarrow | Flatten arrays, decode codes, deduplicate |
| Model | dbt, DuckDB | Build analyst-facing gold marts |
| Orchestrate | Apache Airflow | Schedule, retry, SLA monitoring |
| Quality | dbt tests, pytest | Every mart record passed validation |

---

## Key Engineering Decisions

**Incremental by day, not full refresh.**
Each run fetches only new data using a watermark stored in DuckDB. Re-running the same day is safe — files are overwritten, never duplicated.

**Daily windows to avoid deep pagination.**
The OpenFDA API runs on Elasticsearch. Deep `skip` pagination causes timeouts at scale. Daily windows keep skip values under 6,000 — no timeouts, predictable performance.

**Medallion architecture on S3.**
Raw data lands in `bronze/` and is never modified. Transformations write to `silver/`. dbt reads silver and writes gold. Each layer is independently replayable.

**Rejected records are tracked, not dropped.**
Anything that fails quality checks lands in `silver/rejected/` with a reason column. Analysts can trust that everything in the mart earned its place.

**Drug names use FDA's own normalization.**
The OpenFDA API embeds `openfda.generic_name` in each drug record — FDA-standardized generic names with no ambiguity. No external normalization service needed.

---

## Data Source

[OpenFDA Drug Adverse Events API](https://open.fda.gov/apis/drug/event/)
21M+ reports, updated quarterly, free and public. No license required.

**January 2024 baseline:**
- 106,399 total reports
- ~3,400 records per weekday, ~500 per weekend day
- 40 raw fields per report including nested drug and reaction arrays

---

## Project Structure

```
drug-safety-watch/
├── ingestion/              # Bronze layer — API client, watermark
│   ├── fda_client.py       # OpenFDA pagination, S3 upload
│   └── watermark.py        # DuckDB watermark read/write
├── transform/              # Silver layer — cleaning, flattening
│   └── clean.py            # Flatten, decode, validate, lineage assertion
├── drug_safety_watch/      # Gold layer — dbt project
│   ├── dbt_project.yml     # Project config, materializations, vars
│   └── models/
│       ├── staging/        # 1:1 with silver Parquet, views
│       ├── intermediate/   # Joins, business logic, views
│       └── marts/          # Analyst-facing tables
├── dags/                   # Airflow orchestration (Phase 5)
├── tests/
│   ├── unit/               # Pure function tests, no S3
│   └── integration/        # API and schema validation
└── docs/
    ├── engineering_log.md  # Decisions, bugs, lessons learned
    └── data_dictionary.md  # Field definitions for analysts
```

---

## Setup

```bash
git clone https://github.com/iamparody/drug-safety-watch.git
cd drug-safety-watch

python3 -m venv .venv
source .venv/bin/activate

pip install -e ".[dev]"

cp .env.example .env
# Add: FDA_API_KEY, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION, S3_BUCKET
```

**Run ingestion (bronze):**
```bash
python3 -m ingestion.fda_client
```

**Run transform (silver):**
```bash
python3 -m transform.clean
```

**Run dbt (gold):**
```bash
cd drug_safety_watch && dbt build
```

**Run tests:**
```bash
pytest tests/ -v
```

---

## Engineering Log

All decisions, bugs, and lessons learned are documented in [docs/engineering_log.md](docs/engineering_log.md). This includes the deep pagination problem, the medallion architecture decision, WSL-specific debugging, and the incremental load design.
