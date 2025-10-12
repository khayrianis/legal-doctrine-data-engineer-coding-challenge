[← Back to README](../../README.md)

# Dagster Workflows Documentation

## Overview

This project includes several Dagster workflows (jobs) that orchestrate the ETL pipeline for legal documents.

## Assets

The pipeline consists of the following assets:

1. **`raw_legal_docs`** — Loads legal documents from JSONL
   - Blocking check: `check_required_fields` — Ensures required columns exist and are non-null (id, publication_date, language, title, raw_text). `act_number` is optional.

2. **`manifest_table`** — Loads manifest metadata from CSV

3. **`normalized_acts`** — Normalizes raw legal documents
    - Blocking checks:
       - `check_normalized_required_fields` — Verifies presence and non-nullness of schema-required fields: id, country, publication_date, language, act_type, title, articles, source_format, sha256.
       - `check_normalized_language_enum` — Ensures language ∈ {fr, ar, en}.
       - `check_normalized_source_format_enum` — Ensures source_format ∈ {pdf_text, pdf_scan, html}.
       - `check_normalized_publication_date_format` — Ensures publication_date is a Date type and ISO YYYY-MM-DD compatible.
       - `check_normalized_articles_structure` — Ensures articles is a non-empty list of structs with fields {number: string, text: string}.
       - `check_normalized_sha256_format` — Ensures sha256 is a 64-character lowercase hex string.

4. **`acts_jsonl`** — Exports normalized data to JSONL file

5. **`data_quality_report`** — Generates a Markdown report summarizing data quality

6. **`requests_log_sql`** — Writes the reasoning-only SQL section to a Markdown file

## Jobs (Workflows)

### 1. `etl_report_job` — Complete ETL Pipeline + Reports

Runs the full pipeline from raw data ingestion to export.

**Execution order:**
1. `raw_legal_docs` (with validation)
2. `manifest_table`
3. `normalized_acts` (with all validation checks)
4. `acts_jsonl` (export to file)
5. `data_quality_report` (Markdown report)
6. `requests_log_sql` (SQL reasoning deliverable)

**Run from command line:**
```bash
dagster job execute -m legal_doctrine_data_engineer_coding_challenge.definitions -j etl_report_job
```

**Run from Dagster UI:**
1. Open Dagster UI: `dagster dev`
2. Navigate to Jobs → etl_report_job
3. Click "Launchpad" → "Launch Run"


## Schedules

### `hourly_normalization_schedule`

Runs the ETL report job every hour at minute 0.

**To enable in Dagster UI:**
1. Start Dagster: `dagster dev`
2. Go to Automation → Schedules
3. Find `hourly_normalization_schedule`
4. Toggle to "Running"

**Cron schedule:** `0 * * * *` (every hour at minute 0)

## Running the Workflows

### Using Dagster UI (Recommended)

1. **Start Dagster:**
   ```bash
   cd legal-doctrine-data-engineer-coding-challenge/
   source .venv/bin/activate
   dagster dev
   ```

2. **Open browser:** http://localhost:3000

3. **Materialize assets:**
   - Go to "Assets" tab
   - Select all assets (or specific ones)
   - Click "Materialize selected"

4. **Run a job:**
   - Go to "Jobs" tab
   - Select the job you want
   - Click "Launch Run"

### Using Command Line

**Check definitions:**
```bash
dagster definitions validate -m legal_doctrine_data_engineer_coding_challenge.definitions
```

**List all jobs:**
```bash
dagster job list -m legal_doctrine_data_engineer_coding_challenge.definitions
```

**Execute a job:**
```bash
dagster job execute -m legal_doctrine_data_engineer_coding_challenge.definitions -j etl_report_job
```

**Materialize specific assets:**
```bash
dagster asset materialize -m legal_doctrine_data_engineer_coding_challenge.definitions --select raw_legal_docs
```

## Asset Checks

All asset checks are **blocking**, meaning:
- If a check fails, the asset materialization fails
- Downstream assets won't run if upstream checks fail
- The JSONL file will only be created if all validation passes

## Output Files

- **Normalized JSONL:** `data/normalized/acts.jsonl`
- **Data Quality Report (Markdown):** `data/normalized/data_quality_report.md`
- **SQL Reasoning (Markdown):** `data/normalized/sql_requests_log.md`

## Monitoring

**View run history:**
- Dagster UI → Runs tab

**View asset lineage:**
- Dagster UI → Assets → Global Asset Lineage

**Check logs:**
- Click on any asset or job run to view detailed logs
