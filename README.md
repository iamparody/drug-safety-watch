# Drug Safety Watch

> A production-grade pharmacovigilance data pipeline that transforms 21M+ raw FDA adverse event reports into a reliable, analyst-ready data product for drug safety officers.

![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.3-017CEE?logo=apacheairflow&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.12-FF694B?logo=dbt&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-2.0-FFF000?logo=duckdb&logoColor=black)
![AWS S3](https://img.shields.io/badge/AWS%20S3-Lakehouse-FF9900?logo=amazons3&logoColor=white)
![CI](https://github.com/iamparody/drug-safety-watch/actions/workflows/ci.yml/badge.svg)

---

## The Problem

The FDA publishes 21M+ adverse event reports through its FAERS database — one of the most important public health datasets in existence. The data is free. It is not usable.

Each report is a nested JSON object with coded fields (`"1"` = serious, `"2"` = not serious), inconsistent drug names, and no documented schema. An analyst cannot query it. A safety officer cannot act on it.

This pipeline solves that. It pulls the raw data, cleans it, and delivers a fact table where every row is a confirmed adverse event — decoded, deduplicated, and joined — ready for a dashboard or a SQL query.

**North star question:**
> For any given drug, how many serious adverse events were reported this quarter vs last, and what reactions are driving the severity?

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                   OpenFDA REST API                      │
│              21M+ adverse event reports                 │
└──────────────────────────┬──────────────────────────────┘
                           │  paginated daily windows
                           ▼
┌─────────────────────────────────────────────────────────┐
│               INGESTION  (ingestion/)                   │
│  • Watermark-based incremental loads                    │
│  • 1-day windows to avoid Elasticsearch deep pagination │
│  • Idempotent: re-running a day overwrites, never dups  │
└──────────────────────────┬──────────────────────────────┘
                           │  raw Parquet
                           ▼
              S3  bronze/faers_YYYYMMDD.parquet
                           │
                           ▼
┌─────────────────────────────────────────────────────────┐
│               TRANSFORM  (transform/)                   │
│  • Flatten nested drug/reaction arrays into rows        │
│  • Decode all coded fields (sex, age unit, outcome)     │
│  • Reject invalid records → silver/rejected/ + DuckDB   │
│  • Lineage assertion: bronze rows = silver + rejected   │
└──────────┬──────────────────────────────┬───────────────┘
           │  events Parquet              │  drugs / reactions Parquet
           ▼                             ▼
  S3  silver/events/            S3  silver/drugs/
                                    silver/reactions/
                           │
                           ▼
┌─────────────────────────────────────────────────────────┐
│               MODELING  (drug_safety_watch/)            │
│  dbt + DuckDB                                           │
│  staging/       → 1:1 with silver, views               │
│  intermediate/  → 3-way join on safetyreportid         │
│  marts/         → fct_adverse_events (576k rows)        │
└──────────────────────────┬──────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────┐
│               ORCHESTRATION  (dags/)                    │
│  Apache Airflow 3.3                                     │
│  faers_ingestion:      ingest → check_volume → trigger  │
│  faers_transform_dbt:  transform → check_quality → dbt  │
└─────────────────────────────────────────────────────────┘
```

| Layer | Location | Rule |
|-------|----------|------|
| Bronze | `s3://…/raw/` | Raw from API, immutable |
| Silver | `s3://…/silver/` | Cleaned, decoded, flattened |
| Gold | `data/gold.duckdb` | Analyst-facing marts |
| State | `data/warehouse.duckdb` | Watermark + rejection log |

---

## What a Recruiter Should Notice

**This is not a tutorial project.** It replicates the decisions, tradeoffs, and failure modes of a real production pipeline:

- **Medallion architecture** — the industry standard for data lake design. Bronze never changes. Silver is reproducible from bronze. Gold is reproducible from silver. Any layer can be replayed independently.

- **Incremental loads with watermarks** — not a full refresh on every run. The pipeline only fetches what it hasn't seen. A failure mid-run resumes from the last saved window, not from scratch.

- **Data quality as a first-class concern** — records are not silently dropped. Every rejection is logged to DuckDB with a reason. Volume and rejection rate are checked as Airflow tasks before any downstream work runs. The lineage assertion (`bronze rows = silver rows + rejected`) is enforced per file.

- **Self-healing** — if a bronze file is missing for a date (e.g. that day wasn't ingested yet), the transform skips it and continues rather than crashing. Known-empty vs unexpected-failure are handled differently.

- **Tested** — 30+ unit tests with no S3 or API dependencies. CI runs lint, unit tests, and dbt compile on every push.

- **Containerized** — `docker compose up` starts the full pipeline. No "works on my machine."

- **Documented** — every architectural decision, bug encountered, and lesson learned is in `docs/engineering_log.md`. The engineering log is the artifact that separates engineers who understand their system from engineers who just built it.

---

## Stack

| Concern | Tool | Why |
|---------|------|-----|
| Ingestion | Python + requests | Simple REST client, full control over pagination |
| Storage | AWS S3 + Parquet | Cheap, columnar, schema-preserving |
| Transform | Python + pandas | Row-level logic; Spark is overkill at this volume |
| Modeling | dbt + DuckDB | SQL-native transforms, zero infra, S3-native via httpfs |
| Orchestration | Apache Airflow 3.3 | Industry standard, retries, SLA, DAG visibility |
| Quality | dbt tests + custom checks | Declarative tests for schema; custom checks for volume |
| CI | GitHub Actions | Lint + unit tests + dbt compile on every PR |
| Container | Docker + docker-compose | Single command to run the full pipeline |

---

## Quick Start

**Local (venv):**
```bash
git clone https://github.com/iamparody/drug-safety-watch.git
cd drug-safety-watch

python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

cp .env.example .env
# Fill in: FDA_API_KEY, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION, S3_BUCKET
```

**Docker:**
```bash
cp .env.example .env  # fill in credentials
docker compose build
docker compose up
# Airflow UI → http://localhost:8080
```

**Run each layer manually:**
```bash
python3 -m ingestion.fda_client          # bronze: fetch → S3
python3 -m transform.clean               # silver: clean → S3
cd drug_safety_watch && dbt build        # gold: model + test
pytest tests/unit/ -v                    # unit tests (no credentials needed)
```

---

## Project Structure

```
drug-safety-watch/
├── ingestion/              # Bronze layer
│   ├── fda_client.py       # OpenFDA pagination, S3 upload, watermark
│   └── watermark.py        # DuckDB state: watermark + rejection log
├── transform/              # Silver layer
│   └── clean.py            # Flatten, decode, validate, lineage
├── drug_safety_watch/      # Gold layer — dbt project
│   └── models/
│       ├── staging/        # Views: 1:1 with silver Parquet
│       ├── intermediate/   # Views: joins + business logic
│       └── marts/          # Tables: analyst-facing
├── quality/                # Data quality checks
│   └── checks.py           # Volume + rejection rate assertions
├── dags/                   # Airflow DAGs
│   ├── faers_ingestion.py  # Bronze ingestion DAG
│   └── faers_transform_dbt.py  # Transform + dbt DAG
├── tests/
│   ├── unit/               # Pure function tests, no S3 or API
│   └── integration/        # Live API + schema validation
├── docker/
│   └── profiles.yml        # dbt connection config for containers
├── docs/
│   ├── engineering_log.md  # Every decision, bug, and lesson learned
│   └── data_dictionary.md  # Field definitions for analysts
├── Dockerfile
├── docker-compose.yml
└── .env.example
```

---

## Key Engineering Decisions

**Daily windows, not monthly.** The OpenFDA API runs on Elasticsearch. Deep `skip` pagination causes timeouts above ~6,000 records. Daily windows keep every request under that limit — no timeouts, predictable performance, with the tradeoff of more API calls per run.

**Quarantine over rejection.** Only 4 hard reject criteria: missing report ID, no drug, no reaction, unparseable date. Everything else is retained with fallbacks. Rejected records go to `silver/rejected/` with a reason column — source data is never destroyed.

**DuckDB for state.** Watermarks and rejection logs live in a local DuckDB file. No external database, no connection pooling, no infra. DuckDB also powers the gold mart via httpfs — it reads S3 Parquet directly in SQL.

**Lineage assertion per file.** After every transform window: `len(events) + len(rejected) == len(bronze)`. If a row disappears silently, the pipeline raises immediately. This is the cheapest form of end-to-end data lineage.

---

## Data

**Source:** [OpenFDA Drug Adverse Events API](https://open.fda.gov/apis/drug/event/)
Free, public, no license required. 21M+ reports updated quarterly.

**Baseline (Jan 2024, 8 days):**
- Bronze: 25,438 raw reports
- Silver: 25,438 events, 89,179 drug rows, 73,668 reaction rows
- Gold: 576,236 fact rows (1 row per report × drug × reaction)
- Rejected: 0

**Analyst warning:** `fct_adverse_events` has one row per report × drug × reaction. A report with 3 drugs and 4 reactions = 12 rows. Always use `COUNT(DISTINCT safetyreportid)` to count events, never `COUNT(*)`.

---

## Docs

- [Engineering Log](docs/engineering_log.md) — decisions, bugs, tradeoffs, lessons
- [Data Dictionary](docs/data_dictionary.md) — every field in `fct_adverse_events` defined
