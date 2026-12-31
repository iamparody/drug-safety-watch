# Engineering Log

A running record of decisions, bugs, lessons, and best practices encountered while building the Drug Safety Watch pipeline.

---

## Entry 003 — Silver Layer: Transform, Flatten & Data Quality
**Date:** 2026-12-22
**Phase:** Day 25–27 (Data Transformation, Quality Gates, Schema Design)

### What We Built
- `transform/clean.py` — reads daily bronze Parquet from S3, cleans and flattens it, writes three silver tables back to S3
- `tests/unit/test_clean.py` — 21 unit tests covering every decode and rejection function
- End-to-end lineage assertion: `len(silver) + len(rejected) == len(bronze)` enforced per file

### Silver Schema Design

**Why three tables, not one?**
Each adverse event report has one patient but multiple drugs and multiple reactions. Storing everything in one row means arrays — analysts can't query arrays directly. Flattening into three tables gives:

| Table | Grain | Rows (8 days) |
|-------|-------|---------------|
| `silver/events/` | One row per report | 25,438 |
| `silver/drugs/` | One row per report + drug | 89,179 |
| `silver/reactions/` | One row per report + reaction | 73,668 |

`safetyreportid` is the join key across all three. dbt will join them in the intermediate layer.

**Average fan-out:** ~3.5 drugs per report, ~2.9 reactions per report. A single event generates roughly 6–7 rows across silver when you count drugs and reactions together.

### Coded Fields Decoded

All coded values are decoded before they leave the transform layer. No magic numbers reach analysts.

| Field | Raw | Decoded |
|-------|-----|---------|
| `patient.patientsex` | 0/1/2 | unknown/male/female |
| `serious` | "1"/"2" | True/False (note: "2" = not serious) |
| `patient.patientonsetageunit` | 800–805 | decade/years/months/weeks/days/hours |
| `reactionoutcome` | 1–6 | recovered/recovering/not_recovered/recovered_with_sequelae/fatal/unknown |
| `drugcharacterization` | 1/2/3 | suspect/concomitant/interacting |

**The `serious` field is counterintuitive.** `"1"` means serious, `"2"` means not serious. This trips people up. The decoded boolean `is_serious` removes the ambiguity.

### Drug Name Normalization

28% of drug records have no `openfda` block — the FDA couldn't match the reported product to its database. The fallback chain:

1. `openfda.generic_name[0]` — FDA-normalized, preferred
2. `medicinalproduct` — reporter-submitted brand name, uppercased
3. `None` — record kept, name is unknown

No records are rejected for a missing drug name. The drug row is retained with `generic_name = None`.

### Data Quality: Quarantine Over Rejection

**Principle:** retain as much data as possible. Only reject what genuinely cannot be processed. Everything else gets cleaned with a fallback.

Hard reject criteria (the only four):
- `safetyreportid` is null — cannot join to anything
- `patient.drug` is null or empty — no drug identified
- `patient.reaction` is null or empty — no reaction identified
- `receivedate` is not parseable — cannot place in time

Rejected rows go to `silver/rejected/faers_YYYYMMDD.parquet` with a `rejection_reason` column. Source data is never destroyed.

**Result on 8 days of Jan 2024:** 0 rejected records. The FDA's own API validation is strict enough that the data it returns already passes our gates.

### Lineage Assertion

After every file: `len(valid) + len(rejected) == len(bronze_rows)`. If this fails, the pipeline raises immediately. Airflow will catch it, skip the watermark update, and alert. The assertion is not optional — it's how we guarantee the pipeline never silently drops data.

### What We Learned About the Data

**Age unit distribution:** 801 (years) covers 62% of records. The other 38% are split between unknown (36%), decade (1%), months/days/hours (<1%). Age is frequently missing for older reports — this is expected in pharmacovigilance.

**Weekend effect is real.** Jan 6 (Saturday): 668 reports. Jan 7 (Sunday): 464 reports. Jan 8 (Monday): 3,970 reports. Adverse events don't stop on weekends — reporting does. Analysts should know this before drawing trend conclusions.

**`reactionmeddrapt` is already clean.** MedDRA preferred terms are standardized medical vocabulary. No decode needed — "Skin cancer", "Epilepsy", "Gait disturbance" are the terms as written in the standard.

### Testing Lessons

**`is` vs `==` for numpy booleans.**
`df["is_serious"] is True` fails — pandas `.map()` returns `np.True_`, not Python's `True`. `is` checks object identity; `np.True_ is not True`. Always use `==` for boolean value assertions on DataFrame columns.

**Unit tests use no S3, no API.**
All 21 unit tests run in ~1.7 seconds with no external dependencies. They test pure functions with synthetic DataFrames. Integration tests (hitting real API) stay separate and are marked as such.

### Numbers
- Bronze input: **25,438 reports** across 8 days
- Silver events: **25,438 rows** (100% retained)
- Silver drugs: **89,179 rows** (~3.5 drugs/report)
- Silver reactions: **73,668 rows** (~2.9 reactions/report)
- Rejected: **0**
- Unit tests: **21 passing**
- Integration tests: **3 passing**
- Total test suite: **24/24**

---

## Entry 008 — Data Quality Monitoring
**Date:** 2026-12-31
**Phase:** Day 38–39 (Observability, Quality Gates)

### What We Built
- `quality/checks.py` — two pure check functions: `check_volume` and `check_rejection_rate`
- `check_volume` task added to `faers_ingestion` DAG — runs after ingest, before triggering transform
- `check_quality` task added to `faers_transform_dbt` DAG — runs after transform, before dbt_build
- 8 unit tests covering all pass/fail/edge cases

### Pipeline Flow After This Phase
```
faers_ingestion:   ingest >> check_volume >> trigger_transform_dbt
faers_transform:   transform >> check_quality >> dbt_build
```
If either check fails, Airflow marks the task red, retries 3×, and stops downstream execution. Nothing broken reaches the gold layer silently.

### The Two Checks

**Volume check** — after ingestion, assert `records_fetched >= 100`.
- Threshold based on observed data: weekday runs average ~3,500 records/day, weekends ~500. 100 is the floor below which something is clearly wrong (API down, empty window returned, S3 write silently failed).
- Reads from the DuckDB watermark — no extra S3 round-trip needed.
- Skips on the first run (`records_fetched = None`) so a fresh environment doesn't fail before it has any history.

**Rejection rate check** — after transform, assert `rejected / total < 5%`.
- A sudden spike means the FDA changed their API schema and our decoder is now misidentifying fields. 5% is generous — observed rate on clean data is 0%.
- Raises a specific message: "Source schema may have changed." This tells the on-call engineer exactly where to look.

### What Makes This a DE Best Practice

**Checks as tasks, not inline assertions.**
Putting the checks in separate Airflow tasks means you can see which step failed in the UI without reading logs. `ingest ✓ → check_volume ✗` is immediately actionable. An exception inside the ingest task would just show `ingest ✗` with no hint of what passed.

**Pure functions, not framework code.**
`check_volume` and `check_rejection_rate` take plain ints. They have no Airflow imports, no boto3, no DuckDB. They can be called from a test, a notebook, a CLI script — anywhere. The DAG is just the wiring. This is the right separation.

**Thresholds are explicit, not magic.**
`MIN_RECORDS_PER_RUN = 100` is documented with the reasoning (weekday ~3,500, weekend ~500 — 100 is the floor). A future engineer changing the threshold knows why it was set where it was.

### What Could Be Done Better

**Thresholds belong in config, not code.**
Right now tightening the threshold requires a code change, commit, and deploy. In production these should be env vars or a config file: `VOLUME_MIN_RECORDS=100`, `MAX_REJECTION_RATE=0.05`. An ops team shouldn't need to touch Python to tune alerting sensitivity.

**Volume check reads a single cumulative counter.**
`records_fetched` in the watermark is the total across the entire run, not per-day. If ingestion ran for 14 days and day 3 had 0 records, the total still passes. A better check would assert that *each individual window* produced records — which requires per-window logging, not just the run total.

**No historical baseline.**
The threshold is a hand-tuned constant. A more robust approach is a rolling average: flag a run if it's more than 2 standard deviations below the trailing 30-day mean. This adapts to real data patterns (quarterly bursts, seasonal drops). Great Expectations and Soda Core both offer this out of the box — worth adopting when the pipeline moves to production.

### Numbers
- New module: `quality/checks.py` — 36 lines
- New tasks: 2 (one per DAG)
- Unit tests added: 8

---

## Entry 009 — Self-Healing Pipelines
**Date:** 2026-12-31
**Phase:** Day 40–41 (Fault Tolerance, Dead Letter Queue)

### What We Built
- `rejection_log` table in `warehouse.duckdb` — per-reason rejection counts per day, queryable without scanning S3
- `log_rejections(file_date, reason_counts)` — called from `transform_window` after every file
- `get_rejection_summary()` — returns all rejection history in one query
- Graceful skip in `run_transform` — missing bronze files skip instead of crashing the whole run
- 3 unit tests: all-missing windows, unexpected errors re-raise, mixed good/missing windows

### Part 1: Rejection Log (Dead Letter Queue Summary)

Rejected records already land in `silver/rejected/faers_YYYYMMDD.parquet` on S3. The problem: answering "how many records were rejected last quarter and why?" requires scanning every file in that S3 prefix — slow and expensive.

The fix: after each `transform_window`, write rejection reason counts to a `rejection_log` table in DuckDB:

```
rejection_log
  file_date       DATE
  rejection_reason VARCHAR   -- e.g. "no_drug", "missing_safetyreportid"
  count           INTEGER
  logged_at       TIMESTAMP
  PRIMARY KEY (file_date, rejection_reason)
```

The full rejected records (with all columns) stay on S3 for forensics. DuckDB holds the aggregated summary for fast operational queries. This is the classic **hot/cold data pattern** — fast metadata store for queries, cheap object storage for the raw data.

To query rejections:
```python
from ingestion.watermark import get_rejection_summary
for row in get_rejection_summary():
    print(row["file_date"], row["rejection_reason"], row["count"])
```

### Part 2: Graceful Skip for Missing Bronze Files

Previously, if `transform_window` was called for a date with no bronze file on S3, boto3 raised `ClientError: NoSuchKey` and the entire `run_transform` loop crashed. This meant:
- Transform triggered before ingestion finished → entire run failed
- A single missing day during backfill → all subsequent days skipped

The fix wraps each `transform_window` call:
```python
except ClientError as e:
    if e.response["Error"]["Code"] == "NoSuchKey":
        print(f"Skipping {current}: bronze file not found.")
        skipped += 1
    else:
        raise  # AccessDenied, throttling, etc. still propagate
```

**Why only NoSuchKey?**
A missing file means that day wasn't ingested — expected during partial runs or when transform runs ahead of ingestion. Any other S3 error (AccessDenied, throttling, network failure) is unexpected and should propagate so the engineer knows about it. Silently swallowing all S3 errors would mask real infrastructure problems.

The return dict gains a `skipped` key so the quality check and Airflow logs can report how many windows were skipped.

### What Makes This a DE Best Practice

**Dead letter queues are observability infrastructure.**
The S3 rejected Parquet files are the dead letter queue — the full record is preserved for reprocessing. The DuckDB summary is the monitoring layer — it answers operational questions fast. Keeping both follows the same principle as event streaming systems (Kafka DLQ + metrics dashboard): full fidelity storage + fast aggregate query.

**Idempotent writes.**
`log_rejections` uses `ON CONFLICT DO UPDATE`. Running transform twice on the same date overwrites the counts, not duplicates them. This is the correct pattern for any pipeline that might retry — writes must be idempotent at every layer.

**Fail fast on the unexpected, skip the expected.**
The `ClientError` catch only handles `NoSuchKey` — a known, expected condition. All other errors re-raise immediately. This is a critical pattern in data engineering: distinguish between "expected empty" (skip gracefully) and "unexpected failure" (raise loudly). Swallowing all exceptions is how silent data loss happens.

**The watermark already provides backfill.**
Part 1 of the original plan was "explicit backfill on failure." After reviewing the code, it was already there: `run_incremental` saves the watermark *per window*, not per run. A failure mid-run leaves the watermark at the last successful window. The next trigger picks up from there automatically — no extra code needed. Recognizing what already works and not adding code for it is the right call.

### What Could Be Done Better

**`watermark.py` is doing two jobs now.**
It started as a single-purpose module for pipeline watermarks. It now also owns the rejection log schema, write, and query functions. As the project grows, `warehouse.py` or `pipeline_state.py` would be a better name and home for all DuckDB state management.

**Per-window volume, not just per-run.**
The volume check still reads the cumulative run total. With the graceful skip now in place, a run that skipped 10 days and processed 4 would still pass the volume check if the 4 days had enough records. The check should cross-reference `skipped` against `total` to catch this.

**No requeue mechanism.**
The dead letter queue holds the data but there's no way to replay it. A production system would have a `reprocess_rejected(start_date, end_date)` function that re-reads the rejected Parquet files, applies updated validation logic, and re-inserts passing records into silver. Worth building in Phase 10+.

### Numbers
- New DuckDB table: `rejection_log`
- New functions: `log_rejections`, `get_rejection_summary`
- Lines changed in `transform/clean.py`: 10 (import + hook + graceful skip)
- Unit tests added: 3

---

## Entry 006 — CI/CD: GitHub Actions
**Date:** 2026-12-31
**Phase:** Day 34–35 (Continuous Integration)

### What We Built
- `.github/workflows/ci.yml` — three-job pipeline that runs on every PR and push to `main`
- `ruff` added to dev dependencies in `pyproject.toml`
- 19 lint errors fixed across `ingestion/`, `transform/`, `dags/`, `tests/`

### Three Jobs

| Job | Command | What it catches |
|-----|---------|-----------------|
| `lint` | `ruff check` | Import order, unused imports, type hint issues |
| `unit-tests` | `pytest tests/unit/` | Transform logic regressions |
| `dbt-compile` | `dbt compile` | Model SQL syntax errors |

### Why `dbt compile` and Not `dbt build`

`dbt build` runs all models and tests against real S3 data. That needs live AWS credentials and costs money on every PR. `dbt compile` renders all Jinja SQL without executing anything — it catches model syntax errors, broken `ref()` calls, and missing variables at zero cost.

Integration tests (`tests/integration/`) are excluded from CI for the same reason — they hit the live OpenFDA API. They run locally only.

### Ruff

Ruff is a Python linter and formatter written in Rust. It replaces flake8, isort, and several other tools in one binary and runs ~100x faster. We use it for import sorting and static analysis only — no auto-formatting.

The 19 errors it found on first run:
- Import blocks unsorted (`I001`) — 6 files
- Unused imports (`F401`) — 4 instances
- Implicit `Optional` type hints (`RUF013`) — 2 instances (`int = None` → `int | None`)
- Two intentional suppressions via `# noqa`: broad exception catch in retry loop (`BLE001`), manual returncode check instead of `check=True` on subprocess (`PLW1510`)

### Numbers
- Workflow file: **1**
- Jobs: **3**
- Lint errors fixed: **19**

---

## Entry 007 — Docker: Containerized Pipeline
**Date:** 2026-12-31
**Phase:** Day 36–37 (Containerization)

### What We Built
- `Dockerfile` — extends `apache/airflow:3.3.2`, installs pipeline dependencies, copies source code
- `docker-compose.yml` — single service, mounts `dags/` and `data/`, passes `.env`
- `docker/profiles.yml` — dbt connection config for inside the container
- Fixed hardcoded `/home/iamparody/airflow-lab` paths in both DAGs

### Design Decisions

**One image, one service.**
No separate scheduler/webserver/worker containers — `airflow standalone` runs everything in one process. That's right for a single-machine dev and staging setup. Production Airflow on Kubernetes with Celery executor is a different beast; this isn't that.

**Extend the official Airflow image.**
Building from a plain `python:3.11` and installing Airflow manually is fragile — Airflow has hundreds of transitive dependencies and a known history of version conflicts. The official image handles all of that; we just add our packages on top.

**Mount `dags/`, copy source code.**
`dags/` is mounted as a volume so changes to DAG files take effect without rebuilding the image. `ingestion/`, `transform/`, and `drug_safety_watch/` are copied into the image — they change less often and don't need live reload.

**`data/` as a volume.**
The DuckDB files (`warehouse.duckdb`, `gold.duckdb`) must persist between container restarts. Mounting `./data` achieves this. If `data/` were inside the image layer, every `docker compose down` would wipe the watermark and the gold database.

**`docker/profiles.yml` for dbt.**
The local `~/.dbt/profiles.yml` has hardcoded paths and local credentials. The container needs its own version pointing at `/opt/airflow/data/gold.duckdb` and reading AWS credentials from env vars. It's mounted read-only at `/home/airflow/.dbt/profiles.yml`.

### Path Fix in DAGs

Both DAGs hardcoded `/home/iamparody/airflow-lab` as the project root. This breaks in any environment that isn't that exact machine. Fix: derive the path from the DAG file's own location.

```python
# before
PROJECT_DIR = "/home/iamparody/airflow-lab"

# after
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
```

This resolves to the project root regardless of where the code runs — local WSL, Docker container, or a remote VM.

### Usage
```bash
docker compose build
docker compose up
# Airflow UI → http://localhost:8080
```

### Numbers
- Images: **1**
- Services: **1**
- Files added: **3** (Dockerfile, docker-compose.yml, docker/profiles.yml)
- Hardcoded paths removed: **3**

---

## Entry 005 — Orchestration Layer: Airflow DAGs
**Date:** 2026-12-22
**Phase:** Day 31–33 (Workflow Orchestration, Scheduling, Task Management)

### What We Built
- `dags/faers_ingestion.py` — ingestion DAG: one task, SLA alert, triggers transform+dbt on success
- `dags/faers_transform_dbt.py` — pipeline DAG: transform task → dbt_build task in sequence
- Configured `AIRFLOW__CORE__DAGS_FOLDER` to point Airflow at the committed `dags/` folder
- Both DAGs registered and visible in the Airflow UI at `localhost:8080`

### Why Two DAGs, Not Three

The pipeline has three stages (ingest → transform → dbt), but we wrote two DAGs. The reason: transform and dbt always run together and in sequence — there's never a reason to run one without the other. Splitting them into separate DAGs would add a `TriggerDagRunOperator` with no operational benefit.

Ingestion is separate because it's time-driven (runs on a schedule), while transform+dbt are event-driven (run when new data arrives). That boundary is where the DAG split belongs.

### Airflow Concepts Applied

**DAG anatomy.** A DAG is a Python file with four things: the DAG container (name, schedule, start_date, catchup), tasks (units of work), dependencies (`>>`), and default_args (retries, retry_delay).

**TaskFlow API.** We used `@task` decorators instead of `PythonOperator`. The difference: TaskFlow is cleaner Python — the function IS the task, no wrapping needed. Return values become XCom automatically.

```python
@task
def ingest() -> None:
    run_incremental()

@task
def transform() -> None:
    run_transform(...)
```

**TriggerDagRunOperator.** Fires another DAG from within a task. Used at the end of `faers_ingestion` to kick off `faers_transform_dbt`. `wait_for_completion=False` means ingestion marks itself done immediately without waiting for the downstream DAG.

**SLA.** Set on the `ingest` task with `sla=timedelta(hours=2)`. Not a kill switch — it's a notification. If ingestion hasn't finished within 2 hours of its scheduled start, Airflow calls the SLA miss callback. The task keeps running.

**`schedule=None`.** Both DAGs use `schedule=None` for now — manual trigger only. For production: `"0 6 1 1,4,7,10 *"` runs quarterly on the 1st of Jan, Apr, Jul, Oct at 6am.

**`catchup=False`.** Without this, Airflow would try to backfill every missed run since `start_date=datetime(2024, 1, 1)`. That's hundreds of runs. `catchup=False` means only the next scheduled run matters.

### How Transform Knows What to Process

The transform DAG doesn't receive a date range from the ingestion DAG. Instead it reads the ingestion watermark from DuckDB — the same DuckDB file that ingestion writes to after each successful window. This keeps the DAGs decoupled: each one reads state from the source of truth rather than passing data between them.

```python
watermark = get_watermark(PIPELINE_NAME)
end_date = watermark
start_date = watermark - timedelta(days=LOOKBACK_DAYS)
run_transform(start_date=start_date, end_date=end_date)
```

### Airflow 3.x Differences from 2.x

- `airflow users create` is gone — user management moved to the auth manager
- `airflow standalone` auto-generates an admin password, written to `airflow_home/simple_auth_manager_passwords.json.generated`
- DAG folder is configured via `AIRFLOW__CORE__DAGS_FOLDER` env var — no need to edit `airflow.cfg` directly
- The webserver, scheduler, and triggerer all start with one command: `airflow standalone`

### Setup
```bash
# Point Airflow at the committed dags/ folder
export AIRFLOW_HOME=~/airflow-lab/airflow_home
export AIRFLOW__CORE__DAGS_FOLDER=~/airflow-lab/dags

# Initialize DB and start everything
airflow standalone

# In a second terminal — register DAGs immediately without waiting for scheduler
airflow dags reserialize
```

### Numbers
- DAGs written: **2**
- Tasks total: **3** (ingest, transform, dbt_build)
- Retries per task: **3** (retry_delay: 5 min)
- SLA: **2 hours** on ingestion task
- Airflow version: **3.3.2**

---

## Entry 004 — Gold Layer: dbt, DuckDB, and the Modeling Layer
**Date:** 2026-12-22
**Phase:** Day 28–30 (Data Modeling, dbt, Analytics Engineering)

### What We Built
- `drug_safety_watch/` — a dbt project with 5 models across three layers
- `staging/`: three views, one per silver table — `stg_events`, `stg_drugs`, `stg_reactions`
- `intermediate/`: one view — `int_adverse_events`, joins all three staging models
- `marts/`: one table — `fct_adverse_events`, the analyst-facing fact table
- 18 dbt data tests: `not_null`, `unique`, `accepted_values` across all layers
- All 23 tests pass: PASS=23 WARN=0 ERROR=0

### dbt Concepts Covered

**`dbt init` — scaffolding a project.**
Generates the folder structure, `dbt_project.yml`, and default configs. One gotcha: `dbt init models` fails because `model` is a reserved word. The project name must not be a dbt keyword. We used `dbt init drug_safety_watch`.

**`profiles.yml` — credentials, not project config.**
This file lives at `~/.dbt/profiles.yml` on the machine, never in the repo. It holds the connection target: database path, threads, extensions, and S3 credentials loaded from environment variables. The separation is intentional — project config is committed; credentials are not.

**`dbt_project.yml` — project config.**
Defines the project name, profile to use, model paths, and default materializations per layer. We also use the `vars:` block to store the S3 bucket name so it's a single source of truth rather than hardcoded in every model file.

**Three-layer model architecture.**
```
staging/      → 1:1 with silver Parquet, rename fields, light casting only
intermediate/ → join staging models, apply business logic
marts/        → analyst-facing, no raw field names, fully decoded
```
Each layer has a single job. Staging never joins. Intermediate never exposes raw fields. Marts never contain raw logic.

**`{{ ref('model_name') }}` — model dependencies.**
When one model references another via `{{ ref() }}`, dbt builds a dependency graph and executes models in the correct order. It also replaces the reference with the right table name per environment. Never hardcode table names.

**`{{ var('key') }}` — project variables.**
Used to inject environment-specific values without hardcoding. We pass the S3 bucket name via `vars: s3_bucket: "drug-safety-watch-raw"` in `dbt_project.yml` and reference it in every staging model as `{{ var("s3_bucket") }}`.

**Materializations: view vs table.**
- `view` — dbt creates a SQL view, no data stored. Fast to build, slow to query. Right for staging and intermediate.
- `table` — dbt creates a physical table, data stored on disk. Right for marts analysts query repeatedly.

**`schema.yml` — data tests.**
Each model's columns can have tests declared inline:
- `not_null` — fails if any value is NULL
- `unique` — fails if any value repeats
- `accepted_values` — fails if any value is outside the allowed set
Important: `accepted_values` silently ignores NULLs. If a column can be NULL, always pair it with `not_null`.

**`dbt build` — models + tests in one command.**
Builds all models in dependency order, then runs all tests. A test failure does not block downstream models from building, but it shows as a failure in the final summary.

### The Cross-Product Join

`int_adverse_events` joins events × drugs × reactions. A report with 3 drugs and 4 reactions produces 12 rows — this is intentional, not a bug. The correct grain for drug-reaction association analysis requires all combinations.

**The implication for analysts:** never use `COUNT(*)` on `fct_adverse_events`. Always use `COUNT(DISTINCT safetyreportid)` to count events, `COUNT(DISTINCT generic_name)` to count drugs. We documented this in the mart's `schema.yml` description.

### DuckDB httpfs for S3

The `profiles.yml` for DuckDB loads the `httpfs` extension and passes S3 credentials via the `settings:` block. DuckDB's `read_parquet('s3://...')` then works natively in every SQL model — no Python, no boto3, no s3fs needed in the modeling layer.

One gotcha: earlier we tried the `filesystems:` block (a fsspec/s3fs approach). This doesn't work with DuckDB's native S3 driver and throws a confusing `key_id` error. The correct approach for dbt-duckdb is `extensions: [httpfs]` + `settings: s3_access_key_id / s3_secret_access_key / s3_region`.

### Bug: pyarrow Parquet Roundtrip Returns numpy.ndarray

When pandas writes a list-of-dicts column to Parquet (e.g. `patient.drug`), pyarrow stores it as `list<struct>`. When reading back with `pd.read_parquet()`, each cell value comes back as `numpy.ndarray`, not Python `list`.

Our `_rejection_reason` function checked `isinstance(drugs, (list, tuple))` — this returned `False` for numpy arrays, silently quarantining every row. Result: 100% rejection rate on the re-run.

**Fix:** `isinstance(drugs, (list, tuple, np.ndarray))`. The iteration in `_build_drugs` and `_build_reactions` already works for numpy arrays — only the guard needed updating.

**Lesson:** When a code-review "improvement" causes 100% rejection, check the type contract between the write path and the read path, not just the logic.

### Numbers
- Models built: **5** (3 staging views, 1 intermediate view, 1 mart table)
- Mart rows: **576,236** (25,436 reports × avg ~22.6 drug-reaction combinations)
- Data tests: **18** declared, **18 passing**
- Total test suite after Phase 4: **27 passing** (24 unit + 3 integration)
- `dbt build` time: **6.1 seconds**

---

## Entry 001 — Ingestion Layer: OpenFDA API Client
**Date:** 2026-12-21  
**Phase:** Day 8–9 (REST APIs & Error Handling)

### What We Built
A Python client (`ingestion/fda_client.py`) that fetches FDA adverse event reports from the OpenFDA REST API, paginates through results, and saves raw data as Parquet.

### API Lessons

**Why REST and not GraphQL or gRPC?**  
The source dictates the protocol — OpenFDA exposes REST, so we use REST. GraphQL is for clients that need flexible queries; we want all fields. gRPC is for internal high-speed services. REST fits batch ingestion perfectly.

**API key placement matters.**  
OpenFDA requires the API key as the first parameter: `?api_key=KEY&search=...`. Placing it elsewhere returns a 500 error. Without a key, rate limit is 240 req/min; with one, 1,000 req/min.

**URL encoding is not automatic.**  
When constructing URLs manually, special characters like `[` and `]` must be percent-encoded (`%5B`, `%5D`). Python's `requests` library handles this automatically when you pass a `params` dict — building URLs as strings bypasses that and causes silent failures or empty responses.

**The `+` vs space problem in Lucene queries.**  
OpenFDA uses Elasticsearch/Lucene syntax for date ranges: `receivedate:[20240101 TO 20240331]`. When passed through `requests` params dict, spaces encode to `+` correctly. Writing literal `+` in the string and then passing through params double-encodes it to `%2B`, which the API rejects with a 500.

### WSL-Specific Issue
Python's SSL handshake freezes indefinitely in certain WSL + Python 3.14 environments. Diagnosis: `ssl.py` or `selectors.py` appears in the traceback on `Ctrl+C`. Fix: test connectivity first with `curl` from the terminal — if curl works but Python hangs, it's a WSL networking issue, not an API or code problem. In our case, using `requests` with a `params` dict (not a manually built URL) resolved it after the URL encoding was corrected.

### Testing Lessons

**Integration tests hit the real API.**  
No mocks here — mocking the FDA API would let tests pass while the real integration breaks. We test against the live API with a small record cap.

**`limit` ≠ total records fetched.**  
`limit` controls page size (records per API call), not how many records to fetch total. Without a `max_records` cap, a test with `limit=10` on a 325,806-record dataset would paginate for hours. Always add a cap for integration tests.

**`-s` flag in pytest shows print output.**  
`pytest -v` shows pass/fail. `pytest -v -s` also streams stdout — essential when debugging API calls or long-running fetches.

### Best Practices Applied
- Raw data saved as Parquet (columnar, compressed, schema-preserving) not CSV
- Idempotent: re-running the same quarter overwrites, never duplicates
- One file per quarter: `faers_2024Q1.parquet` — natural for incremental loads
- API key loaded from `.env`, never hardcoded
- `.env` is gitignored; `.env.example` is committed as a template

### Numbers
- Q1 2024: **325,806 records**
- API page size used: 1,000 records (production), 100 (tests)
- Test runtime: ~16 seconds for 3 tests (100 records each)

---

## Entry 002 — Incremental Loading, Watermarks & S3
**Date:** 2026-12-21  
**Phase:** Day 23–24 (Incremental Loads, CDC, Idempotency & Backfills)

### What We Built
- Rewrote ingestion from a single full fetch into daily window-based incremental loads
- Watermark table in DuckDB tracks last successfully processed date per pipeline
- Raw Parquet files land directly in AWS S3 (`s3://drug-safety-watch-raw/raw/`)
- Per-window watermark updates so a mid-run failure resumes from the last saved day

### Incremental Load Design

**Why not full refresh every run?**  
Full refresh re-fetches data you already have. For 325,806 records at ~12s/page that's 8+ hours per run. Incremental loads only fetch what's new — a quarterly pipeline runs in minutes, not hours.

**Watermark pattern.**  
A `pipeline_watermarks` table in DuckDB stores `last_processed_date` per pipeline. On each run: read watermark → compute start date → fetch only new windows → update watermark. If no watermark exists, start from the beginning (backfill).

**Backfill window (lookback).**  
FDA sometimes backdates adverse event reports — a report received in February may carry a `receivedate` of December. We look back 14 days on every run to catch late-arriving data. This is standard CDC practice.

**Per-window watermark saves.**  
Writing the watermark only after the entire month completes means a failure loses all progress. Writing it after each daily window means the worst case is re-fetching one day.

### The Deep Pagination Problem

**Root cause of timeouts.**  
OpenFDA runs on Elasticsearch. Deep pagination (high `skip` values) is expensive — `skip=17000` means the server scans 17,000 records before returning your page. The deeper you go, the slower and more timeout-prone. This is not an API bug; it's how Elasticsearch works.

**Wrong fix:** bigger timeouts, more retries, mid-window saves. These are patches.  
**Right fix:** windows small enough that `skip` never gets high.

**The fix was one line.**  
Changing `WINDOW_DAYS = 6` to `WINDOW_DAYS = 1` reduced max skip from ~20,000 to ~6,000. No more timeouts. This is the lesson: understand the system you're querying before tuning retry logic.

**Daily record volumes are uneven.**  
Weekdays: 3,000–6,000 records. Weekends: 400–700 records. Fewer adverse events are reported on weekends. This is real signal — analysts should know reports are batch-submitted by healthcare providers mostly on business days.

### AWS Setup

- **S3** as the raw data layer (the "lake" in the lakehouse)
- **IAM user** with `AmazonS3FullAccess` — least privilege: pipeline only touches S3
- **boto3** — AWS SDK for Python, handles S3 uploads
- **s3fs** — makes S3 behave like a filesystem; DuckDB and pandas use it to query S3 Parquet directly without downloading

**Local vs production:**  
Local dev uses `data/raw/` on disk. Production swaps that for S3 — the code change is minimal. This is the lakehouse pattern: object storage as the raw layer, query engines on top.

### WSL + Python 3.14 SSL Issue (Full History)

This took significant debugging time. The sequence:
1. `requests` with `params` dict worked on first run
2. After URL changes, `requests` hung indefinitely in `ssl.py` — WSL + Python 3.14 SSL bug
3. Tried `httpx` — same hang, different library, same root cause
4. Tried `subprocess curl` with pipes — hung in `selectors.py` (WSL pipe issue)
5. Tried `os.system curl` with temp file — shell `&` in URLs broke the command
6. Reverted to `requests` with `params` dict — works again

**Lesson:** When debugging, go back to the last working state before adding more patches. The original `requests` with `params` dict worked — the issue was URL construction, not the HTTP library.

### Retry Pattern
```
3 attempts per page
5s → 10s → 15s wait between attempts (linear backoff)
RuntimeError raised after all 3 fail — no silent swallowing
flush=True on all print statements — no output buffering
```

### Numbers
- January 2024: **~106,000 records** across 31 days
- Daily average: **~3,400 records/day** (weekdays), **~500/day** (weekends)
- Per-page fetch time: **~12 seconds** (API-bound, not network-bound)
- Files in S3: one Parquet per day, `raw/faers_YYYYMMDD_YYYYMMDD.parquet`
- Practical scope for dev: **8–10 days = ~25,000 records** — enough for all pipeline layers

---
