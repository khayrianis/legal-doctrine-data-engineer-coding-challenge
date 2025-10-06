# Dagster Workflows Documentation

## Overview

This project includes several Dagster workflows (jobs) that orchestrate the ETL pipeline for legal documents.

## Assets

The pipeline consists of the following assets:

1. **`raw_legal_docs`** -  Loads legal documents from JSONL
   - Has blocking check: `check_required_fields`

2. **`manifest_table`** - Loads manifest metadata from CSV

3. **`normalized_acts`** - Normalizes raw legal documents
   - Has blocking checks:
     - `check_normalized_required_fields`
     - `check_normalized_language_enum`
     - `check_normalized_source_format_enum`
     - `check_normalized_publication_date_format`
     - `check_normalized_articles_structure`
     - `check_normalized_sha256_format`

4. **`normalized_acts_jsonl`** - Exports normalized data to JSONL file

## Jobs (Workflows)

### 1. `etl_job` - Complete ETL Pipeline

Runs the full pipeline from raw data ingestion to export.

**Execution order:**
1. `raw_legal_docs` (with validation)
2. `manifest_table`
3. `normalized_acts` (with all validation checks)
4. `normalized_acts_jsonl` (export to file)

**Run from command line:**
```bash
dagster job execute -m legal_doctrine_data_engineer_coding_challenge.definitions -j etl_job
```

**Run from Dagster UI:**
1. Open Dagster UI: `dagster dev`
2. Navigate to Jobs → etl_job
3. Click "Launchpad" → "Launch Run"

### 2. `normalize_and_export_job` - Normalization Only

Runs only the normalization and export steps (assumes raw data already exists).

**Run from command line:**
```bash
dagster job execute -m legal_doctrine_data_engineer_coding_challenge.definitions -j normalize_and_export_job
```

### 3. `ingest_raw_data_job` - Data Ingestion Only

Runs only the raw data ingestion steps.

**Run from command line:**
```bash
dagster job execute -m legal_doctrine_data_engineer_coding_challenge.definitions -j ingest_raw_data_job
```

## Schedules

### `daily_etl_schedule`

Runs the full ETL pipeline daily at 2 AM.

**To enable:**
1. Start Dagster: `dagster dev`
2. Go to Automation → Schedules
3. Find `daily_etl_schedule`
4. Toggle to "Running"

**Cron schedule:** `0 2 * * *` (2 AM every day)

## Running the Workflows

### Using Dagster UI (Recommended)

1. **Start Dagster:**
   ```bash
   cd /home/aymen/legal-doctrine-data-engineer-coding-challenge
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
dagster job execute -m legal_doctrine_data_engineer_coding_challenge.definitions -j etl_job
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

- **Raw data (Parquet):** Managed by `PolarsParquetIOManager`
- **Normalized JSONL:** `data/normalized/normalized_acts.jsonl`

## Monitoring

**View run history:**
- Dagster UI → Runs tab

**View asset lineage:**
- Dagster UI → Assets → Global Asset Lineage

**Check logs:**
- Click on any asset or job run to view detailed logs
