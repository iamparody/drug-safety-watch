# Data Dictionary — Drug Safety Watch

Field definitions for analysts querying the gold layer.

---

## `fct_adverse_events`

The primary analyst-facing table. One row per **report × drug × reaction**.

> **Critical:** A single adverse event report with 3 drugs and 4 reactions produces 12 rows in this table. Always use `COUNT(DISTINCT safetyreportid)` to count events. `COUNT(*)` overcounts.

**Source:** OpenFDA FAERS API → bronze S3 → silver S3 → dbt gold mart
**Grain:** One row per unique combination of safety report, drug, and adverse reaction
**Rows (Jan 2024, 8 days):** 576,236

---

### Identifiers

| Column | Type | Description |
|--------|------|-------------|
| `safetyreportid` | VARCHAR | FDA-assigned unique identifier for the adverse event report. Use this to deduplicate when counting events. Never null. |

---

### Time

| Column | Type | Description |
|--------|------|-------------|
| `receive_date` | DATE | Date the FDA received the report from the submitter (reporter, manufacturer, or healthcare provider). Not the date the event occurred. Never null. |
| `report_quarter` | DATE | First day of the calendar quarter containing `receive_date`. Use for quarterly trend analysis. E.g. a report received on 2024-01-15 has `report_quarter = 2024-01-01`. |

---

### Seriousness

All seriousness flags come from the submitter's classification. A report can be serious for multiple reasons simultaneously — the flags are not mutually exclusive.

| Column | Type | Description |
|--------|------|-------------|
| `is_serious` | BOOLEAN | True if the event was classified as serious by the submitter. Serious = resulted in death, hospitalization, disability, life-threatening condition, or other serious outcome. Never null. |
| `is_serious_death` | BOOLEAN | True if the event resulted in the patient's death. A subset of `is_serious`. |
| `is_serious_hospitalization` | BOOLEAN | True if the event caused or prolonged hospitalization. A subset of `is_serious`. |
| `is_serious_lifethreatening` | BOOLEAN | True if the event was life-threatening at the time it occurred (not necessarily fatal). A subset of `is_serious`. |
| `is_serious_disabling` | BOOLEAN | True if the event caused a significant, persistent, or permanent disability. A subset of `is_serious`. |

---

### Patient Demographics

| Column | Type | Description |
|--------|------|-------------|
| `sex` | VARCHAR | Patient sex as reported. Values: `male`, `female`, `unknown`. Approximately 36% of records have `unknown` — reporting is inconsistent across submitters. |
| `age` | FLOAT | Patient age as reported. Interpret together with `age_unit`. Null when not reported (~40% of records). |
| `age_unit` | VARCHAR | Unit for the `age` field. Values: `years`, `months`, `weeks`, `days`, `hours`, `decade`, `unknown`. The vast majority (62%) are `years`. |
| `country` | VARCHAR | Country of the primary reporter (not necessarily the patient's country). ISO country code or full country name depending on submitter format. |

---

### Drug

| Column | Type | Description |
|--------|------|-------------|
| `drug_name` | VARCHAR | FDA-normalized generic drug name from `openfda.generic_name`. This is the preferred field for drug identification — it's standardized by the FDA, not free-text from the reporter. Null when the FDA couldn't match the reported product to its database (~28% of drug records). |
| `is_identified_drug` | BOOLEAN | True when `drug_name` is not null — the FDA successfully matched the reported product to a known generic. Use this to filter to fully-identified drugs when analysis requires complete drug identification. |
| `drug_characterization` | VARCHAR | The submitter's classification of the drug's role in the event. Values: `suspect` (believed to have caused the reaction), `concomitant` (taken at the same time, not suspected), `interacting` (may have interacted with the suspect drug). |
| `drug_indication` | VARCHAR | The condition the drug was prescribed or taken for, as reported. Free-text from the submitter — expect inconsistent casing and spelling. Null when not reported. |
| `drug_route` | VARCHAR | How the drug was administered. Examples: `oral`, `intravenous`, `subcutaneous`, `topical`. Free-text from submitter. Null when not reported. |

---

### Reaction

| Column | Type | Description |
|--------|------|-------------|
| `reaction_term` | VARCHAR | The adverse reaction using MedDRA (Medical Dictionary for Regulatory Activities) preferred terms. MedDRA is the international standard medical vocabulary — terms are consistent and queryable. Examples: `Skin cancer`, `Epilepsy`, `Gait disturbance`, `Nausea`. Never null. |
| `reaction_outcome` | VARCHAR | The outcome of the reaction at the time of reporting. Values: `recovered` (patient fully recovered), `recovering` (patient recovering at time of report), `not_recovered` (patient had not recovered), `fatal` (patient died), `unknown` (outcome not reported or not known). Never null — records with no outcome code are assigned `unknown`. |

---

## Common Queries

**Count serious adverse events by drug this quarter:**
```sql
SELECT
    drug_name,
    COUNT(DISTINCT safetyreportid) AS serious_event_count
FROM fct_adverse_events
WHERE is_serious = true
  AND report_quarter = '2024-01-01'
  AND is_identified_drug = true
GROUP BY drug_name
ORDER BY serious_event_count DESC
LIMIT 20;
```

**Top reactions for a specific drug:**
```sql
SELECT
    reaction_term,
    COUNT(DISTINCT safetyreportid) AS report_count,
    COUNT(DISTINCT CASE WHEN reaction_outcome = 'fatal' THEN safetyreportid END) AS fatal_count
FROM fct_adverse_events
WHERE drug_name = 'IBUPROFEN'
GROUP BY reaction_term
ORDER BY report_count DESC
LIMIT 10;
```

**Quarter-over-quarter trend:**
```sql
SELECT
    report_quarter,
    COUNT(DISTINCT safetyreportid)                                              AS total_events,
    COUNT(DISTINCT CASE WHEN is_serious THEN safetyreportid END)               AS serious_events,
    ROUND(100.0 * COUNT(DISTINCT CASE WHEN is_serious THEN safetyreportid END)
        / COUNT(DISTINCT safetyreportid), 1)                                   AS serious_pct
FROM fct_adverse_events
GROUP BY report_quarter
ORDER BY report_quarter;
```

**Rejection summary (operational):**
```sql
-- Run in warehouse.duckdb, not gold.duckdb
SELECT file_date, rejection_reason, count
FROM rejection_log
ORDER BY file_date DESC;
```

---

## Source Caveats

- **Reporting bias is real.** Adverse events are voluntarily reported. Under-reporting is widespread. High counts for a drug may reflect reporting culture, not actual risk.
- **Causality is not established.** The FDA does not validate that the drug caused the reaction. The reporter suspected a connection — that's all this data confirms.
- **Weekend effect.** Reports spike on Mondays. Healthcare providers batch-submit on business days. Avoid day-of-week analysis without accounting for this.
- **28% of drugs are unidentified.** The `is_identified_drug = false` population is real and large. Filtering it out silently biases analysis toward well-known branded drugs.
