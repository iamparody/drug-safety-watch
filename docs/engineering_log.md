# Engineering Log

A running record of decisions, bugs, lessons, and best practices encountered while building the Drug Safety Watch pipeline.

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
