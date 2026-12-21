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
