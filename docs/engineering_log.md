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
